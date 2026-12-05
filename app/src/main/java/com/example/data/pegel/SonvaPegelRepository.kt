package com.example.data.pegel

import androidx.datastore.preferences.core.Preferences
import androidx.datastore.preferences.core.doublePreferencesKey
import androidx.room.withTransaction
import com.example.data.model.BassBoostMode
import com.example.data.preferences.UserPrefKeys
import com.example.playback.pegel.BAND_COUNT
import com.example.playback.pegel.GAIN_LIMIT_DB
import com.example.playback.pegel.Preset
import com.example.playback.pegel.ReverbRoom
import com.example.playback.pegel.SoundState
import com.example.playback.pegel.SoundStateJson
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.json.JSONArray
import org.json.JSONException
import kotlin.math.abs

enum class PegelNameError {
  Empty,
  Duplicate,
}

class PegelNameException(val error: PegelNameError) : Exception(error.name)

data class PegelProfile(
  val id: Long,
  val name: String,
  val state: SoundState,
  val updatedAt: Long,
)

data class PegelSavedDevice(
  val key: String,
  val label: String,
  val profileId: Long?,
  val lastSeen: Long,
  val type: String? = null,
  val suggestion: String? = null,
)

sealed interface LegacyMigrationResult {
  data object AlreadyMigrated : LegacyMigrationResult
  data object NoLegacyKeys : LegacyMigrationResult
  data class Migrated(
    val legacyProfileId: Long?,
    val legacyPresetId: Long?,
    val savedLegacyName: Boolean,
  ) : LegacyMigrationResult
}

/**
 * Coordinates relational storage in [SonvaPegelDatabase] (Room) and lightweight preferences /
 * working state in [PegelSettingsStore] (DataStore), plus fail-safe one-time legacy EQ migration.
 */
class SonvaPegelRepository(
  private val db: SonvaPegelDatabase,
  val store: PegelSettingsStore,
  private val clock: () -> Long = { System.currentTimeMillis() },
) {
  private val lock = Mutex()

  val profilesFlow: Flow<List<PegelProfile>> = db.profiles().observeAll().map { rows ->
    rows.map { it.toDomain() }
  }

  val customPresetsFlow: Flow<List<Preset>> = db.presets().observeAll().map { rows ->
    rows.map { it.toDomain() }
  }

  val devicesFlow: Flow<List<PegelSavedDevice>> = db.devices().observeAll().map { rows ->
    rows.map { it.toDomain() }
  }

  val snapshotFlow: Flow<PegelStoredSnapshot> = store.snapshotFlow

  suspend fun createProfile(rawName: String, state: SoundState): Result<PegelProfile> = lock.withLock {
    val name = cleanName(rawName) ?: return fail(PegelNameError.Empty)
    val cleanState = state.normalized()
    return try {
      val created = db.withTransaction {
        if (db.profiles().byName(name) != null) throw PegelNameException(PegelNameError.Duplicate)
        val ts = clock()
        val id = db.profiles().insert(
          ProfileEntity(
            name = name,
            stateJson = SoundStateJson.encode(cleanState),
            updatedAt = ts,
          )
        )
        PegelProfile(id = id, name = name, state = cleanState, updatedAt = ts)
      }
      store.writeWorking(cleanState, created.id)
      Result.success(created)
    } catch (e: PegelNameException) {
      Result.failure(e)
    } catch (_: android.database.sqlite.SQLiteConstraintException) {
      fail(PegelNameError.Duplicate)
    }
  }

  suspend fun saveProfile(profileId: Long, state: SoundState): Boolean = lock.withLock {
    val cleanState = state.normalized()
    val updated = db.withTransaction {
      val existing = db.profiles().byId(profileId) ?: return@withTransaction false
      db.profiles().setState(existing.id, SoundStateJson.encode(cleanState), clock())
      true
    }
    if (updated) {
      store.writeWorking(cleanState, profileId)
    }
    updated
  }

  suspend fun renameProfile(profileId: Long, rawNewName: String): Result<Unit> = lock.withLock {
    val newName = cleanName(rawNewName) ?: return fail(PegelNameError.Empty)
    return try {
      db.withTransaction {
        val current = db.profiles().byId(profileId) ?: return@withTransaction
        val conflict = db.profiles().byName(newName)
        if (conflict != null && conflict.id != profileId) {
          throw PegelNameException(PegelNameError.Duplicate)
        }
        db.profiles().setName(current.id, newName, clock())
      }
      Result.success(Unit)
    } catch (e: PegelNameException) {
      Result.failure(e)
    } catch (_: android.database.sqlite.SQLiteConstraintException) {
      fail(PegelNameError.Duplicate)
    }
  }

  suspend fun loadProfile(profileId: Long): PegelProfile? = lock.withLock {
    val entity = db.profiles().byId(profileId) ?: return@withLock null
    val profile = entity.toDomain()
    store.writeWorking(profile.state, profile.id)
    profile
  }

  suspend fun deleteProfile(profileId: Long) = lock.withLock {
    val snap = store.readSnapshot()
    db.withTransaction {
      // Devices referencing profileId have profileId automatically set to NULL via ForeignKey.SET_NULL
      db.profiles().delete(profileId)
    }
    if (snap.activeProfileId == profileId) {
      store.writeWorking(snap.working, null)
    }
  }

  suspend fun getProfileById(profileId: Long): PegelProfile? =
    db.profiles().byId(profileId)?.toDomain()

  suspend fun createCustomPreset(rawName: String, gainsDb: List<Float>): Result<Preset> = lock.withLock {
    val name = cleanName(rawName) ?: return fail(PegelNameError.Empty)
    val cleanGains = SoundState(gainsDb = gainsDb).normalized().gainsDb
    val gainsJson = encodeGainsJson(cleanGains)
    return try {
      val preset = db.withTransaction {
        if (db.presets().byName(name) != null) throw PegelNameException(PegelNameError.Duplicate)
        val id = db.presets().insert(PresetEntity(name = name, gainsJson = gainsJson))
        Preset("$CUSTOM_PRESET_PREFIX$id", name, cleanGains, builtIn = false)
      }
      Result.success(preset)
    } catch (e: PegelNameException) {
      Result.failure(e)
    } catch (_: android.database.sqlite.SQLiteConstraintException) {
      fail(PegelNameError.Duplicate)
    }
  }

  suspend fun deleteCustomPreset(presetId: String) = lock.withLock {
    val rowId = presetId.removePrefix(CUSTOM_PRESET_PREFIX).toLongOrNull() ?: return@withLock
    db.withTransaction {
      db.presets().delete(rowId)
    }
  }

  suspend fun seeDevice(key: String, label: String): PegelSavedDevice = lock.withLock {
    val cleanKey = key.trim()
    require(cleanKey.isNotEmpty()) { "device key cannot be blank" }
    db.withTransaction {
      val existing = db.devices().byKey(cleanKey)
      val entity = DeviceEntity(
        key = cleanKey,
        label = label.trim().ifEmpty { existing?.label ?: cleanKey },
        profileId = existing?.profileId,
        lastSeen = clock(),
        type = existing?.type,
        suggestion = existing?.suggestion,
      )
      db.devices().upsert(entity)
      entity.toDomain()
    }
  }

  suspend fun bindProfileToDevice(deviceKey: String, label: String, profileId: Long?) = lock.withLock {
    val cleanKey = deviceKey.trim()
    if (cleanKey.isEmpty()) return@withLock
    db.withTransaction {
      val existing = db.devices().byKey(cleanKey)
      val validProfileId = profileId?.let { id -> db.profiles().byId(id)?.id }
      db.devices().upsert(
        DeviceEntity(
          key = cleanKey,
          label = label.trim().ifEmpty { existing?.label ?: cleanKey },
          profileId = validProfileId,
          lastSeen = existing?.lastSeen ?: clock(),
          type = existing?.type,
          suggestion = existing?.suggestion,
        )
      )
    }
  }

  suspend fun setDeviceTypeAndSuggestion(
    deviceKey: String,
    type: String?,
    suggestion: String?,
  ) = lock.withLock {
    val existing = db.devices().byKey(deviceKey) ?: return@withLock
    db.withTransaction {
      db.devices().upsert(existing.copy(type = type, suggestion = suggestion))
    }
  }

  suspend fun forgetDevice(deviceKey: String) = lock.withLock {
    db.withTransaction {
      db.devices().delete(deviceKey)
    }
    if (store.readSnapshot().lastDeviceKey == deviceKey) {
      store.writeLastDeviceKey(null)
    }
  }

  suspend fun profileForDevice(deviceKey: String): PegelProfile? {
    val device = db.devices().byKey(deviceKey) ?: return null
    val profileId = device.profileId ?: return null
    return db.profiles().byId(profileId)?.toDomain()
  }

  /**
   * Fail-safe, one-time migration from legacy SONVA `eq_*` DataStore keys into Pegel Room + DataStore.
   *
   * Order of durability:
   * 1. Reads legacy `eq_*` keys without mutating or deleting them.
   * 2. Persists any non-flat `"SONVA Legacy"` profile / custom preset in Room FIRST (idempotent).
   * 3. Atomically writes `pegel_*`, `sonva_master_volume_percent = 100`, and `pegel_legacy_eq_migrated_v1 = true`
   *    into DataStore LAST. If step 2 throws, step 3 is never reached, so the migration safely retries later.
   */
  suspend fun migrateLegacyEqIfNeeded(
    beforeCommitHookForTesting: (suspend () -> Unit)? = null,
  ): LegacyMigrationResult = lock.withLock {
    if (store.isLegacyEqMigrated()) return@withLock LegacyMigrationResult.AlreadyMigrated

    val prefs = store.rawPreferences()
    if (!hasAnyLegacyEqKeys(prefs)) {
      store.markLegacyEqMigratedOnly()
      return@withLock LegacyMigrationResult.NoLegacyKeys
    }

    val legacyEnabled = prefs[UserPrefKeys.EQ_ENABLED] ?: true
    val legacyBassDb = (prefs[UserPrefKeys.EQ_BASS_DB] ?: 0.0).toFloat().coerceIn(0f, 10f)
    val legacyBassMode = BassBoostMode.fromWireName(prefs[UserPrefKeys.EQ_BASS_MODE])
    val legacyTrebleDb = (prefs[UserPrefKeys.EQ_TREBLE_DB] ?: 0.0).toFloat().coerceIn(-10f, 10f)
    val legacyVirtOn = prefs[UserPrefKeys.EQ_VIRTUALIZER_ENABLED] ?: false
    val legacyVirtBass = (prefs[UserPrefKeys.EQ_VIRTUAL_BASS] ?: 0.0).toFloat().coerceIn(0f, 10f)
    val legacySelectedPreset = prefs[UserPrefKeys.EQ_SELECTED_PRESET]
    val legacyHasCustom = prefs[UserPrefKeys.EQ_HAS_CUSTOM_PRESET] ?: false

    val bandsRaw = (0 until BAND_COUNT).map { idx ->
      (prefs[doublePreferencesKey("eq_band_$idx")] ?: 0.0).toFloat()
    }
    val foldedGains = List(BAND_COUNT) { idx ->
      val tilt = if (idx >= 7) legacyTrebleDb * 0.7f else 0f
      (bandsRaw[idx] + tilt).coerceIn(-GAIN_LIMIT_DB, GAIN_LIMIT_DB)
    }

    val customRaw = (0 until BAND_COUNT).map { idx ->
      (prefs[doublePreferencesKey("eq_custom_band_$idx")] ?: 0.0).toFloat()
    }
    val customNonFlat = legacyHasCustom && customRaw.any { abs(it) >= 0.05f }

    val mappedPresetId = when (legacySelectedPreset?.trim()?.lowercase()) {
      null, "" -> "flat"
      "flat" -> "flat"
      "bass boost", "bass" -> "bass"
      "rock" -> "rock"
      "pop" -> "pop"
      "jazz" -> "jazz"
      "classical" -> "classical"
      "electronic" -> "electronic"
      "vocal" -> "vocal"
      "custom" -> null
      else -> null
    }

    val migratedWorking = SoundState(
      eqOn = legacyEnabled,
      gainsDb = foldedGains,
      presetId = if (abs(legacyTrebleDb) >= 0.05f) null else mappedPresetId,
      bassOn = legacyBassDb > 0.05f,
      bassStrength = (legacyBassDb / 10f).coerceIn(0f, 1f),
      loudnessOn = false,
      loudnessStrength = 0.3f,
      virtualizerOn = legacyVirtOn,
      virtualizerStrength = (legacyVirtBass / 10f).coerceIn(0f, 1f),
      reverb = ReverbRoom.NONE,
      balance = 0f,
    ).normalized()

    val migratedCutoffHz = when (legacyBassMode) {
      BassBoostMode.DEEP -> 50
      BassBoostMode.WARM -> 90
      BassBoostMode.PUNCHY -> 110
    }

    val workingIsNonFlat = migratedWorking.gainsDb.any { abs(it) >= 0.05f } ||
      migratedWorking.bassOn ||
      migratedWorking.virtualizerOn

    var createdProfileId: Long? = null
    var createdPresetId: Long? = null

    if (workingIsNonFlat || customNonFlat) {
      db.withTransaction {
        beforeCommitHookForTesting?.invoke()
        if (workingIsNonFlat) {
          val existingProfile = db.profiles().byName(LEGACY_NAME)
          createdProfileId = if (existingProfile != null) {
            existingProfile.id
          } else {
            db.profiles().insert(
              ProfileEntity(
                name = LEGACY_NAME,
                stateJson = SoundStateJson.encode(migratedWorking),
                updatedAt = clock(),
              )
            )
          }
        }
        val presetSourceGains = if (customNonFlat) customRaw else if (workingIsNonFlat && migratedWorking.gainsDb.any { abs(it) >= 0.05f }) migratedWorking.gainsDb else null
        if (presetSourceGains != null) {
          val existingPreset = db.presets().byName(LEGACY_NAME)
          createdPresetId = if (existingPreset != null) {
            existingPreset.id
          } else {
            val cleanPresetGains = SoundState(gainsDb = presetSourceGains).normalized().gainsDb
            db.presets().insert(
              PresetEntity(
                name = LEGACY_NAME,
                gainsJson = encodeGainsJson(cleanPresetGains),
              )
            )
          }
        }
      }
    } else {
      beforeCommitHookForTesting?.invoke()
    }

    store.commitLegacyMigration(
      enabled = legacyEnabled,
      bassCutoffHz = migratedCutoffHz,
      workingState = migratedWorking,
      activeProfileId = createdProfileId,
      masterVolumePercent = PegelSettings.MASTER_VOLUME_DEFAULT_PERCENT,
    )

    LegacyMigrationResult.Migrated(
      legacyProfileId = createdProfileId,
      legacyPresetId = createdPresetId,
      savedLegacyName = createdProfileId != null || createdPresetId != null,
    )
  }

  private fun hasAnyLegacyEqKeys(prefs: Preferences): Boolean {
    if (prefs.contains(UserPrefKeys.EQ_ENABLED) ||
      prefs.contains(UserPrefKeys.EQ_MASTER_VOLUME) ||
      prefs.contains(UserPrefKeys.EQ_BASS_DB) ||
      prefs.contains(UserPrefKeys.EQ_BASS_MODE) ||
      prefs.contains(UserPrefKeys.EQ_TREBLE_DB) ||
      prefs.contains(UserPrefKeys.EQ_VIRTUALIZER_ENABLED) ||
      prefs.contains(UserPrefKeys.EQ_VIRTUAL_BASS) ||
      prefs.contains(UserPrefKeys.EQ_SELECTED_PRESET) ||
      prefs.contains(UserPrefKeys.EQ_HAS_CUSTOM_PRESET)
    ) {
      return true
    }
    for (i in 0 until BAND_COUNT) {
      if (prefs.contains(doublePreferencesKey("eq_band_$i")) ||
        prefs.contains(doublePreferencesKey("eq_custom_band_$i"))
      ) {
        return true
      }
    }
    return false
  }

  companion object {
    const val NAME_MAX = 40
    const val CUSTOM_PRESET_PREFIX = "custom:"
    const val LEGACY_NAME = "SONVA Legacy"

    fun cleanName(raw: String): String? =
      raw.trim().take(NAME_MAX).trim().ifEmpty { null }

    fun encodeGainsJson(gainsDb: List<Float>): String =
      JSONArray().also { arr ->
        gainsDb.forEach { arr.put(it.toDouble()) }
      }.toString()

    internal fun ProfileEntity.toDomain(): PegelProfile =
      PegelProfile(
        id = id,
        name = name,
        state = SoundStateJson.decode(stateJson) ?: SoundState(),
        updatedAt = updatedAt,
      )

    internal fun PresetEntity.toDomain(): Preset {
      val gains = try {
        SoundStateJson.gains(JSONArray(gainsJson))
      } catch (_: JSONException) {
        null
      }
      return Preset(
        id = "$CUSTOM_PRESET_PREFIX$id",
        name = name,
        gainsDb = SoundState(gainsDb = gains ?: emptyList()).normalized().gainsDb,
        builtIn = false,
      )
    }

    internal fun DeviceEntity.toDomain(): PegelSavedDevice =
      PegelSavedDevice(
        key = key,
        label = label,
        profileId = profileId,
        lastSeen = lastSeen,
        type = type,
        suggestion = suggestion,
      )

    private fun <T> fail(err: PegelNameError): Result<T> =
      Result.failure(PegelNameException(err))
  }
}
