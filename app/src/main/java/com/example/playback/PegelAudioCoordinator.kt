package com.example.playback

import android.util.Log
import com.example.data.model.BassBoostMode
import com.example.data.model.EqualizerState
import com.example.playback.pegel.AndroidEffectChainFactory
import com.example.playback.pegel.BAND_COUNT
import com.example.playback.pegel.ChainPlan
import com.example.playback.pegel.ChainStatus
import com.example.playback.pegel.EffectChainFactory
import com.example.playback.pegel.EffectEngine
import com.example.playback.pegel.EngineState
import com.example.playback.pegel.GAIN_LIMIT_DB
import com.example.playback.pegel.GLOBAL_SESSION
import com.example.playback.pegel.ReverbRoom
import com.example.playback.pegel.SessionMode
import com.example.playback.pegel.SoundState
import com.example.playback.pegel.Target
import com.example.playback.pegel.Tuning
import com.example.playback.pegel.planFor
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

private const val PEGEL_LOG_TAG = "SonvaPegel"

enum class PegelSessionStrategy {
  IDLE,
  WAITING_FOR_SESSION,
  PRIVATE_SESSION,
  GLOBAL_MIX_FALLBACK,
  FAILED,
}

data class PegelRuntimeStatus(
  val strategy: PegelSessionStrategy = PegelSessionStrategy.IDLE,
  val target: Target = Target.None,
  val audioSessionId: Int = 0,
  val isEffectsActive: Boolean = false,
  val isPlaybackPlaying: Boolean = false,
  val chainStatus: ChainStatus? = null,
  val verification: PegelChainVerification? = null,
  val privateSessionError: String? = null,
  val globalFallbackError: String? = null,
)

/**
 * Coordinates Pegel's unmodified [EffectEngine] inside SONVA for the Pegel-only phase:
 *
 * 1. **Waiting State (`WAITING_FOR_SESSION`)**: While `audioSessionId <= 0` (not yet assigned by
 *    ExoPlayer), effects remain disabled and Global Session `0` is NEVER opened prematurely.
 * 2. **Private Session First**: Once `audioSessionId > 0`, attaches Pegel exclusively to SONVA's
 *    session (`SessionMode.PLAYERS_ONLY`) and verifies chain creation, `ChainStatus.dynamics`,
 *    applied `ChainPlan`, and absence of control loss via [SonvaPegelChainTracker].
 * 3. **Global Mix (Session 0) Fallback**: Only after an actual Private Session (`sessionId > 0`)
 *    fails creation, fails verification, or loses control, falls back to `GLOBAL_SESSION = 0`
 *    under strict playback-coupled lifecycle rules (active ONLY while SONVA is playing).
 *
 * Note on volume handling: In Pegel mode, `ExoPlayer.volume` is pinned to `1f` to avoid stacking
 * SONVA's legacy `masterVolume = 0.7f` (-3.1 dB) attenuation before Pegel's headroom & limiter.
 * Legacy `EqualizerState.masterVolume` temporarily has no effect in Pegel mode until
 * `EqualizerScreen` is rebuilt; Pegel's `Loudness` is a loudness-into-limiter booster rather than
 * a substitute for `Master Volume`.
 */
class PegelAudioCoordinator(
  chainFactory: EffectChainFactory = AndroidEffectChainFactory(),
  private val logger: (String) -> Unit = { msg -> Log.i(PEGEL_LOG_TAG, msg) },
) {

  private val chainTracker = SonvaPegelChainTracker(
    delegateFactory = chainFactory,
    onControlLostObserved = { lostSessionId -> onTrackerControlLost(lostSessionId) },
  )
  private val engine = EffectEngine(chainTracker)

  private val _status = MutableStateFlow(PegelRuntimeStatus())
  val status: StateFlow<PegelRuntimeStatus> = _status.asStateFlow()

  private var packageName: String = "com.example"
  private var currentSessionId: Int = 0
  private var isPlaying: Boolean = false
  private var currentEqState: EqualizerState = EqualizerState()

  // Optional programmatic overrides for testing Pegel's Loudness & Reverb support cleanly
  private var loudnessOverrideEnabled: Boolean = false
  private var loudnessOverrideStrength: Float = 0.3f
  private var reverbOverride: ReverbRoom = ReverbRoom.NONE

  private val failedPrivateSessions = mutableSetOf<Int>()
  private var usingGlobalFallback: Boolean = false
  private var isReconciling: Boolean = false
  private var lastPrivateError: String? = null
  private var lastGlobalError: String? = null
  private var lastVerification: PegelChainVerification? = null
  private var lastStrategy: PegelSessionStrategy = PegelSessionStrategy.IDLE

  @Synchronized
  fun initialize(
    packageName: String,
    audioSessionId: Int,
    eqState: EqualizerState,
    playing: Boolean,
  ) {
    this.packageName = packageName.ifBlank { "com.example" }
    this.currentSessionId = audioSessionId.coerceAtLeast(0)
    this.currentEqState = eqState
    this.isPlaying = playing
    this.usingGlobalFallback = false
    this.failedPrivateSessions.clear()
    this.lastPrivateError = null
    this.lastGlobalError = null
    this.lastVerification = null
    logger("Initialized Pegel coordinator (sessionId=${this.currentSessionId}, playing=$playing, eqEnabled=${eqState.enabled})")
    reconcileLocked()
  }

  @Synchronized
  fun onAudioSessionIdChanged(newSessionId: Int) {
    val cleanId = newSessionId.coerceAtLeast(0)
    if (cleanId == currentSessionId) return
    val oldId = currentSessionId
    if (oldId > 0) {
      engine.onSessionClosed(oldId)
    }
    currentSessionId = cleanId
    // When ExoPlayer assigns a fresh session ID (or resets to 0 before assigning a new one),
    // clear global fallback so private session is always tried first.
    if (cleanId <= 0 || cleanId !in failedPrivateSessions) {
      usingGlobalFallback = false
      lastPrivateError = null
    }
    logger("Audio session changed: $oldId -> $cleanId")
    reconcileLocked()
  }

  @Synchronized
  fun onPlayingChanged(playing: Boolean) {
    if (this.isPlaying == playing) return
    this.isPlaying = playing
    logger("Playback playing=$playing (sessionId=$currentSessionId, strategy=$lastStrategy)")
    reconcileLocked()
  }

  @Synchronized
  fun onPlaybackEnded() {
    isPlaying = false
    logger("Playback ended -> releasing active Pegel chains")
    reconcileLocked()
  }

  @Synchronized
  fun onPlaybackStopped() {
    isPlaying = false
    logger("Playback idle/stopped -> releasing active Pegel chains")
    reconcileLocked()
  }

  @Synchronized
  fun updateEqualizerState(state: EqualizerState) {
    this.currentEqState = state
    reconcileLocked()
  }

  @Synchronized
  fun setLoudnessTestOverride(enabled: Boolean, strength: Float = 0.3f) {
    this.loudnessOverrideEnabled = enabled
    this.loudnessOverrideStrength = strength.coerceIn(0f, 1f)
    reconcileLocked()
  }

  @Synchronized
  fun setReverbTestOverride(room: ReverbRoom) {
    this.reverbOverride = room
    reconcileLocked()
  }

  /**
   * Checks whether control was lost asynchronously (e.g., another equalizer took control of the
   * Private Session) and transitions to Global Mix `0` only after genuine private failure.
   */
  @Synchronized
  fun checkControlHealth() {
    val shouldBeActive = currentEqState.enabled && isPlaying && currentSessionId > 0
    if (!shouldBeActive) return
    val engState = engine.state.value
    if (lastStrategy == PegelSessionStrategy.PRIVATE_SESSION && engState.target == Target.None) {
      lastPrivateError = "Lost control on private audioSessionId=$currentSessionId"
      failedPrivateSessions += currentSessionId
      usingGlobalFallback = true
      logger("$lastPrivateError -> falling back to Global Mix (0)")
      reconcileLocked()
    } else if (lastStrategy == PegelSessionStrategy.GLOBAL_MIX_FALLBACK && engState.target == Target.None) {
      lastGlobalError = "Lost control on Global Mix (session 0)"
      publishLocked(PegelSessionStrategy.FAILED, engState)
    }
  }

  @Synchronized
  fun shutdown() {
    isPlaying = false
    if (currentSessionId > 0) {
      engine.onSessionClosed(currentSessionId)
    }
    engine.shutdown()
    currentSessionId = 0
    usingGlobalFallback = false
    failedPrivateSessions.clear()
    lastVerification = null
    lastStrategy = PegelSessionStrategy.IDLE
    logger("Pegel coordinator shut down; all native effects released")
    publishLocked(PegelSessionStrategy.IDLE, engine.state.value)
  }

  fun mapToPegelInputs(state: EqualizerState): Pair<SoundState, Tuning> {
    val gains = List(BAND_COUNT) { idx ->
      val band = state.bandsDb.getOrElse(idx) { 0f }
      val trebleTilt = if (idx >= 7) state.trebleDb * 0.7f else 0f
      (band + trebleTilt).coerceIn(-GAIN_LIMIT_DB, GAIN_LIMIT_DB)
    }
    val soundState = SoundState(
      eqOn = state.enabled,
      gainsDb = gains,
      presetId = state.selectedPreset.lowercase(),
      bassOn = state.bassDb > 0.05f,
      bassStrength = (state.bassDb / 10f).coerceIn(0f, 1f),
      loudnessOn = loudnessOverrideEnabled,
      loudnessStrength = loudnessOverrideStrength,
      virtualizerOn = state.virtualizerEnabled,
      virtualizerStrength = (state.virtualBass / 10f).coerceIn(0f, 1f),
      reverb = reverbOverride,
      balance = 0f,
    ).normalized()

    val bassCutoffHz = when (state.bassMode) {
      BassBoostMode.DEEP -> 50
      BassBoostMode.WARM -> 90
      BassBoostMode.PUNCHY -> 110
    }
    val tuning = Tuning(
      bassCutoffHz = bassCutoffHz,
      bassMaxDb = 15,
      loudnessMaxDb = 20,
    ).normalized()
    return soundState to tuning
  }

  @Synchronized
  private fun onTrackerControlLost(lostSessionId: Int) {
    if (isReconciling) return
    val shouldBeActive = currentEqState.enabled && isPlaying && currentSessionId > 0
    if (!shouldBeActive) return
    if ((lostSessionId == currentSessionId && lastStrategy == PegelSessionStrategy.PRIVATE_SESSION) ||
      (lostSessionId == GLOBAL_SESSION && lastStrategy == PegelSessionStrategy.GLOBAL_MIX_FALLBACK)
    ) {
      checkControlHealth()
    }
  }

  private fun reconcileLocked() {
    isReconciling = true
    try {
      val (soundState, tuning) = mapToPegelInputs(currentEqState)
      val plan: ChainPlan = planFor(soundState, tuning)
      engine.setPlan(plan)

      val shouldBeActive = currentEqState.enabled && isPlaying
      if (!shouldBeActive) {
        // Strict lifecycle: whenever SONVA is paused, stopped, or EQ master switch is OFF,
        // release/disable active Pegel chains immediately so no effect lingers on system audio.
        engine.setEnabled(false)
        lastVerification = null
        publishLocked(PegelSessionStrategy.IDLE, engine.state.value)
        return
      }

      if (currentSessionId <= 0) {
        // Do NOT jump to Global Session 0 simply because ExoPlayer has not assigned a sessionId yet.
        engine.setEnabled(false)
        lastVerification = null
        if (lastStrategy != PegelSessionStrategy.WAITING_FOR_SESSION) {
          logger("Waiting for ExoPlayer audioSessionId > 0 before attaching Pegel effects")
        }
        publishLocked(PegelSessionStrategy.WAITING_FOR_SESSION, engine.state.value)
        return
      }

      val canTryPrivate = currentSessionId !in failedPrivateSessions && !usingGlobalFallback
      if (canTryPrivate) {
        engine.setMode(SessionMode.PLAYERS_ONLY)
        engine.onSessionOpened(currentSessionId, packageName)
        engine.setEnabled(true)

        val engState = engine.state.value
        val verification = chainTracker.verifySession(
          sessionId = currentSessionId,
          expectedPlan = plan,
          expectedEnabled = true,
          engineState = engState,
          expectedTargetMatches = engState.target is Target.Players,
        )
        if (!engState.failed && engState.target is Target.Players && verification.passed) {
          lastVerification = verification
          lastPrivateError = null
          logger(
            "Pegel ACTIVE on PRIVATE sessionId=$currentSessionId " +
              "(dynamics=${engState.status?.dynamics}, virt=${engState.status?.virtualizer}, reverb=${engState.status?.reverb})"
          )
          publishLocked(PegelSessionStrategy.PRIVATE_SESSION, engState)
          return
        }

        val reason = verification.failureReason
          ?: if (engState.failed) "EffectEngine failed on private sessionId=$currentSessionId"
          else "Private sessionId=$currentSessionId verification did not pass"
        lastPrivateError = reason
        failedPrivateSessions += currentSessionId
        engine.onSessionClosed(currentSessionId)
        usingGlobalFallback = true
        logger("Private sessionId=$currentSessionId failed ($reason) -> falling back to Global Mix (0)")
      }

      // Fallback ONLY after actual private-session failure or control loss
      engine.setMode(SessionMode.GLOBAL_ONLY)
      engine.setEnabled(true)
      val globalState = engine.state.value
      val globalVerification = chainTracker.verifySession(
        sessionId = GLOBAL_SESSION,
        expectedPlan = plan,
        expectedEnabled = true,
        engineState = globalState,
        expectedTargetMatches = globalState.target == Target.GlobalMix,
      )
      lastVerification = globalVerification

      if (!globalState.failed && globalState.target == Target.GlobalMix && globalVerification.passed) {
        lastGlobalError = null
        logger(
          "Pegel ACTIVE on GLOBAL_SESSION=0 fallback " +
            "(dynamics=${globalState.status?.dynamics}, virt=${globalState.status?.virtualizer})"
        )
        publishLocked(PegelSessionStrategy.GLOBAL_MIX_FALLBACK, globalState)
      } else {
        val reason = globalVerification.failureReason
          ?: "Global Audio Mix (session 0) unavailable or control denied"
        lastGlobalError = reason
        logger("Pegel FAILED on Global Mix (session 0): $reason")
        publishLocked(PegelSessionStrategy.FAILED, globalState)
      }
    } finally {
      isReconciling = false
    }
  }

  private fun publishLocked(strategy: PegelSessionStrategy, engState: EngineState) {
    lastStrategy = strategy
    val active = engState.target != Target.None && !engState.failed && isPlaying && currentEqState.enabled
    _status.value = PegelRuntimeStatus(
      strategy = strategy,
      target = engState.target,
      audioSessionId = when (engState.target) {
        Target.GlobalMix -> GLOBAL_SESSION
        is Target.Players -> currentSessionId
        Target.None -> currentSessionId
      },
      isEffectsActive = active,
      isPlaybackPlaying = isPlaying,
      chainStatus = engState.status,
      verification = lastVerification,
      privateSessionError = lastPrivateError,
      globalFallbackError = lastGlobalError,
    )
  }
}
