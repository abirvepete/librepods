package me.kavishdevar.librepods.core.devices

import android.annotation.SuppressLint
import android.bluetooth.BluetoothAdapter
import android.bluetooth.BluetoothDevice
import android.content.Context
import android.os.Build
import android.util.Log
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import java.util.concurrent.atomic.AtomicBoolean
import me.kavishdevar.librepods.core.bluetooth.MacAddress
import me.kavishdevar.librepods.core.bluetooth.aacp.AACPManager
import me.kavishdevar.librepods.core.bluetooth.aacp.rtbuddy.proto.SensorServiceType
import me.kavishdevar.librepods.core.bluetooth.aacp.types.AppleEvent
import me.kavishdevar.librepods.core.bluetooth.aacp.types.ControlCommandIdentifier
import me.kavishdevar.librepods.core.bluetooth.att.ATTHandle
import me.kavishdevar.librepods.core.bluetooth.att.ATTManager
import me.kavishdevar.librepods.core.data.StemAction
import me.kavishdevar.librepods.core.data.apple.BuddyState
import me.kavishdevar.librepods.core.data.audio.MicrophoneFrame
import me.kavishdevar.librepods.core.data.audio.MicrophoneState
import me.kavishdevar.librepods.core.data.recording.Recording
import me.kavishdevar.librepods.core.data.recording.RecordingState
import me.kavishdevar.librepods.core.utils.GestureDetector
import me.kavishdevar.librepods.core.utils.HeadTracking
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

private const val TAG = "AppleDevice"

@SuppressLint("MissingPermission")
class AppleDevice(
    override val context: Context,
    override val bluetoothAdapter: BluetoothAdapter,
    override val bluetoothDevice: BluetoothDevice,
    currentState: ConnectionState
) : Device<AppleState, AppleSettings, AppleMetadata> {
    override val macAddress = MacAddress(bluetoothDevice.address)
    private val _state = MutableStateFlow(AppleState())
    override val state = _state.asStateFlow()

    private val _settings = MutableStateFlow(AppleSettings())
    override val settings = _settings.asStateFlow()

    private val _metadata = MutableStateFlow(AppleMetadata())
    override val metadata = _metadata.asStateFlow()

    private val _connectionState = MutableStateFlow(currentState)
    override val connectionState: StateFlow<ConnectionState> = _connectionState.asStateFlow()

    private val _events = MutableSharedFlow<AppleEvent>()
    val events = _events.asSharedFlow()

    private val _microphoneFrames = MutableSharedFlow<MicrophoneFrame>(
        extraBufferCapacity = 64
    )
    val microphoneFrames = _microphoneFrames.asSharedFlow()

    private val _connectionNumber = MutableStateFlow(0)
    override val connectionNumber = _connectionNumber.asStateFlow()

    fun loadInitialState(state: AppleState, settings: AppleSettings, metadata: AppleMetadata) {
        _state.value = state
        _settings.value = settings
        _metadata.value = metadata
    }

    // exists because audio processing is done by Service and other parts use Device as source of truth for microphone state and I didn't want to make whole updateState public
    fun updateMicrophoneState(
        transform: (MicrophoneState) -> MicrophoneState
    ) {
        _state.update {
            it.copy(
                microphoneState = transform(it.microphoneState)
            )
        }
    }

    // should use applestate.state which gives the actual state from proximity instead of creating our own ConnectionSTate.AVAILABLE... well
    internal fun updateConnectionState(
        connectionState: ConnectionState
    ) = _connectionState.update { connectionState }

    internal inline fun updateState(
        transform: (AppleState) -> AppleState
    ) {
        _state.update(transform)
    }

    internal inline fun updateMetadata(
        transform: (AppleMetadata) -> AppleMetadata
    ) {
        _metadata.update(transform)
    }

    fun updateSettings(
        transform: (AppleSettings) -> AppleSettings
    ) {
        _settings.update(transform)
    }

    internal suspend fun emitEvent(event: AppleEvent) {
        _events.emit(event)
    }

    internal fun emitMicrophoneFrame(frame: MicrophoneFrame) {
        if (!_microphoneFrames.tryEmit(frame)) Log.w("AppleDevice", "mic frame buffer full, dropped ts=${frame.timestamp}")
    }

    private val deviceScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val isConnecting = AtomicBoolean(false)

    @Volatile
    private var manualDisconnect = false

    private var reconnectJob: Job? = null

    val aacp = AACPManager(this, onDisconnected = ::handleAacpDisconnected)
    val att = ATTManager(this)

    private fun isAclConnected(): Boolean {
        return try {
            val method = BluetoothDevice::class.java.getMethod("isConnected")
            method.isAccessible = true
            method.invoke(bluetoothDevice) as? Boolean ?: false
        } catch (e: Exception) {
            Log.w(TAG, "Failed to query isConnected() for ${macAddress.toRedactedString()}: ${e.message}")
            false
        }
    }

    private fun handleAacpDisconnected() {
        Log.w(TAG, "AACP disconnected for ${macAddress.toRedactedString()} (manual=$manualDisconnect)")
        _state.update {
            it.copy(lastDisconnected = System.currentTimeMillis())
        }
        _connectionState.update {
            ConnectionState.DISCONNECTED
        }

        if (manualDisconnect) return
        if (!isAclConnected()) {
            Log.d(TAG, "ACL already disconnected for ${macAddress.toRedactedString()}, not scheduling AACP reconnect")
            return
        }

        scheduleReconnect("aacp_lost_while_acl_up")
    }

    private fun scheduleReconnect(reason: String) {
        reconnectJob?.cancel()
        reconnectJob = deviceScope.launch {
            val delaysMs = longArrayOf(1_000L, 2_000L, 4_000L, 8_000L, 10_000L)
            for ((index, waitMs) in delaysMs.withIndex()) {
                delay(waitMs)
                if (manualDisconnect) return@launch
                if (aacp.isConnected()) {
                    _connectionState.update { ConnectionState.CONNECTED }
                    return@launch
                }
                if (!isAclConnected()) {
                    Log.d(TAG, "Stopping AACP reconnect ($reason): ACL is disconnected")
                    return@launch
                }
                Log.i(TAG, "Attempting AACP reconnect #${index + 1} for ${macAddress.toRedactedString()} ($reason)")
                if (connectInternal(fromReconnect = true)) {
                    Log.i(TAG, "AACP reconnect #${index + 1} succeeded for ${macAddress.toRedactedString()}")
                    return@launch
                }
            }
            Log.w(TAG, "Exhausted AACP reconnect attempts for ${macAddress.toRedactedString()}")
        }
    }

    // ik, probably wrong place. TODO
    private val gestureDetector by lazy {
        GestureDetector()
    }

    init {
        updateMetadata {
            it.copy(
                name = bluetoothDevice.alias ?: bluetoothDevice.name ?: "Unknown"
            )
        }

        if (currentState == ConnectionState.AVAILABLE) {
            deviceScope.launch {
                connect()
            }
        }
    }

    override fun connect(): Boolean = connectInternal(fromReconnect = false)

    private fun connectInternal(fromReconnect: Boolean): Boolean {
        if (aacp.isConnected()) {
            _connectionState.update { ConnectionState.CONNECTED }
            return true
        }
        if (!isConnecting.compareAndSet(false, true)) {
            Log.d(TAG, "connect() already in progress for ${macAddress.toRedactedString()}")
            return false
        }

        return try {
            manualDisconnect = false
            if (!fromReconnect) {
                reconnectJob?.cancel()
                reconnectJob = null
            }

            _connectionState.update {
                ConnectionState.CONNECTING
            }

            val success = aacp.connect() // && att.connect()

            if (success) {
                deviceScope.launch {
                    _state.update {
                        it.copy(
                            loudSoundReductionEnabled = readATTCharacteristic(ATTHandle.LOUD_SOUND_REDUCTION)?.getOrNull(0)?.toInt() == 1,
                            transparencyData = readATTCharacteristic(ATTHandle.TRANSPARENCY) ?: byteArrayOf(),
                            hearingAidData = readATTCharacteristic(ATTHandle.HEARING_AID) ?: byteArrayOf()
                        )
                    }
                }

                _connectionState.update {
                    ConnectionState.CONNECTED
                }
                _connectionNumber.update {
                    it + 1
                }
            } else {
                _connectionState.update {
                    ConnectionState.DISCONNECTED
                }
                if (!fromReconnect && !manualDisconnect && isAclConnected()) {
                    scheduleReconnect("connect_failed_while_acl_up")
                }
            }

            success
        } finally {
            isConnecting.set(false)
        }
    }

    override fun disconnect() {
        disconnect(disconnectAcl = false)
    }

    fun disconnect(disconnectAcl: Boolean) {
        manualDisconnect = true
        reconnectJob?.cancel()
        reconnectJob = null

        _state.update {
            it.copy(
                lastDisconnected = System.currentTimeMillis()
            )
        }
        _connectionState.update {
            ConnectionState.DISCONNECTING
        }

        aacp.disconnect()
//        att.disconnect()

        if (disconnectAcl && Build.VERSION.SDK_INT >= Build.VERSION_CODES.CINNAMON_BUN) {
            try {
                bluetoothDevice.disconnect()
            } catch (e: Exception) {
                Log.e(TAG, "couldn't disconnect bluetooth device", e)
            }
        }

        _connectionState.update {
            ConnectionState.DISCONNECTED
        }
    }

    fun setControlCommand(identifier: ControlCommandIdentifier, value: ByteArray): Boolean = aacp.sendControlCommand(identifier.value, value)
    fun setControlCommand(identifier: ControlCommandIdentifier, value: Byte): Boolean = aacp.sendControlCommand(identifier.value, value)
    fun setControlCommand(identifier: ControlCommandIdentifier, value: Int): Boolean = aacp.sendControlCommand(identifier.value, value)
    fun setControlCommand(identifier: ControlCommandIdentifier, value: Boolean): Boolean = aacp.sendControlCommand(identifier.value, value)

    suspend fun writeATTCharacteristic(handle: ATTHandle, value: ByteArray): Boolean {
        val success = att.writeCharacteristic(handle, value)
        if (success) {
            when (handle) {
                ATTHandle.LOUD_SOUND_REDUCTION -> _state.update { it.copy(loudSoundReductionEnabled = value.getOrNull(0)?.toInt() == 1) }
                ATTHandle.TRANSPARENCY -> _state.update { it.copy(transparencyData = value) }
                ATTHandle.HEARING_AID -> _state.update { it.copy(hearingAidData = value) }
            }
        }
        return success
    }

    // can't use att notifications; keeping ATT connected causes airpods to disconnect every few seconds for some reason
    // we will poll the characteristic every 1 seconds instead.
    fun observeATTCharacteristic(handle: ATTHandle): Job = CoroutineScope(Dispatchers.IO).launch {
        while (true) {
            val value = readATTCharacteristic(handle)
            if (value != null) {
                when (handle) {
                    ATTHandle.LOUD_SOUND_REDUCTION -> _state.update { it.copy(loudSoundReductionEnabled = value.getOrNull(0)?.toInt() == 1) }
                    ATTHandle.TRANSPARENCY -> _state.update { it.copy(transparencyData = value) }
                    ATTHandle.HEARING_AID -> _state.update { it.copy(hearingAidData = value) }
                }
            }
            delay(1000.milliseconds)
        }
    }

    suspend fun readATTCharacteristic(handle: ATTHandle): ByteArray? = att.readCharacteristic(handle)

    fun requestMicrophoneStream() = aacp.requestMicrophoneStream()
    fun endMicrophoneStream() {
        aacp.endMicrophoneStream()
        reconnectA2dp()
    }

    fun startRecording(recording: Recording) {
        requestMicrophoneStream()
        updateState {
            it.copy(
                recordingState = RecordingState(
                    isRecording = true,
                    recording = recording
                )
            )
        }
    }
    fun stopRecording() {
        endMicrophoneStream()
        updateState {
            it.copy(
                recordingState = RecordingState(
                    isRecording = false,
                    recording = null
                ),
                microphoneState = MicrophoneState(),
            )
        }
    }

    fun toggleListeningMode(modeBit: Int) {
        val currentByte = state.value.controlStates[ControlCommandIdentifier.LISTENING_MODE_CONFIGS]?.get(0)?.toInt() ?: 0
        val newValue = if ((currentByte and modeBit) != 0) {
            val temp = currentByte and modeBit.inv()
            if (countEnabledModes(temp) >= 2) temp else currentByte
        } else {
            currentByte or modeBit
        }
        setControlCommand(ControlCommandIdentifier.LISTENING_MODE_CONFIGS, newValue)
    }

    fun setLongPressAction(side: String, action: StemAction) {
        _settings.update {
            if (side.lowercase() == "left") it.copy(leftLongPressAction = action) else it.copy(rightLongPressAction = action)
        }
    }

    fun renameDevice(newName: String) {
        aacp.sendRename(newName)
        _metadata.update {
            it.copy(name = newName)
        }
    }

    fun startHeadTracking() {
        val sensorServiceType = when (metadata.value.model) {
            AirPodsModel.AIRPODS_5,
            AirPodsModel.AIRPODS_5_WCC -> {
                SensorServiceType.CMA_COMMAND
            }
            else -> {
                if (metadata.value.version3.ifBlank { "8" }.first().digitToInt() >= 8) SensorServiceType.DEVMOTION6 else SensorServiceType.ACTIVITY
            }
        }
        aacp.setSensorServiceReportInterval(
            sensorServiceType = sensorServiceType,
            interval = _settings.value.headTrackingInterval
        )
        _state.update {
            it.copy(
                headTrackingState = BuddyState.WAITING
            )
        }
    }

    fun stopHeadTracking() {
        val sensorServiceType = when (metadata.value.model) {
            AirPodsModel.AIRPODS_5,
            AirPodsModel.AIRPODS_5_WCC -> {
                SensorServiceType.DEVMOTION6
            }
            else -> {
                if (metadata.value.version3.ifBlank { "8" }.first().digitToInt() >= 8) SensorServiceType.DEVMOTION6 else SensorServiceType.ACTIVITY
            }
        }
        aacp.setSensorServiceReportInterval(
            sensorServiceType = sensorServiceType,
            interval = Duration.ZERO
        )
        _state.update {
            it.copy(
                headTrackingState = BuddyState.INACTIVE,
            )
        }
        gestureDetector.stopDetection()
    }

    // TODO: multiple callbacks
    fun detectHeadGestures(callback: (Boolean) -> Unit) {
        if (state.value.headTrackingState != BuddyState.ACTIVE) startHeadTracking()
        val started = gestureDetector.startDetection(HeadTracking.motionReport, callback)
        if (!started) {
            Log.w(TAG, "Failed to start gesture detection, probably because already running.")
        }
    }

    fun setHeadGesturesEnabled(enabled: Boolean) {
        _settings.update {
            it.copy(headGesturesEnabled = enabled)
        }
    }

    fun setHeadTrackingInterval(interval: Duration) {
        _settings.update {
            it.copy(headTrackingInterval = interval)
        }
        startHeadTracking()
    }

    fun setPostureAlertEnabled(enabled: Boolean) {
        _settings.update {
            it.copy(postureAlertEnabled = enabled)
        }
    }

    fun setPostureAlertThreshold(threshold: Int) {
        _settings.update {
            it.copy(postureAlertThreshold = threshold)
        }
    }

    fun setCustomEqEnabled(enabled: Boolean) {
        aacp.setCustomEq(_state.value.customEq.copy(state = if(enabled) 2 else 1))
    }

    fun setCustomEq(low: Int, mid: Int, high: Int) {
        require(low in 0..100)
        require(mid in 0..100)
        require(high in 0..100)
        aacp.setCustomEq(_state.value.customEq.copy(low = low, mid = mid, high = high))
    }

    // AACPManager sets hrmActive true when a valid reading is received
    fun startHr(): Boolean {
        val success = aacp.setSensorServiceReportInterval(
            sensorServiceType = if (metadata.value.version3.ifBlank { "8" }.first().digitToInt() >= 9) SensorServiceType.HEARTRATE_COMMAND else SensorServiceType.HEARTRATE,
            interval = 1.seconds
        )
        if (success) {
            _state.update {
                it.copy(
                    hrmState = BuddyState.WAITING
                )
            }
        }
        return success
    }
    fun stopHr(): Boolean {
        val success = aacp.setSensorServiceReportInterval(
            sensorServiceType = if (metadata.value.version3.ifBlank { "8" }.first().digitToInt() >= 9) SensorServiceType.HEARTRATE_COMMAND else SensorServiceType.HEARTRATE,
            interval = Duration.ZERO
        )
        if (state.value.hrmState != BuddyState.INACTIVE && success) _state.update {
            it.copy(
                hrmState = BuddyState.INACTIVE,
                currentHeartRate = null
            )
        }
        return success
    }

    fun sendRawPacket(data: ByteArray): Boolean = aacp.sendRawPacket(data)

////    private val _cameraAction = MutableStateFlow(
////        sharedPreferences.getString("camera_action", null)
////            ?.let { value -> StemPressType.entries.find { it.name == value } })
////
////    val cameraAction: StateFlow<StemPressType?> = _cameraAction
////
////    fun setCameraAction(action: StemPressType?) {
////        sharedPreferences.edit {
////            if (action == null) remove("camera_action")
////            else putString("camera_action", action.name)
////        }
////        _cameraAction.value = action
////    }

}

private fun countEnabledModes(byteValue: Int): Int {
    var count = 0
    if ((byteValue and 0x01) != 0) count++
    if ((byteValue and 0x02) != 0) count++
    if ((byteValue and 0x04) != 0) count++
    if ((byteValue and 0x08) != 0) count++
    return count
}
