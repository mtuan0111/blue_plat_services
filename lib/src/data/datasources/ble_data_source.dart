import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'package:flutter/foundation.dart';
import 'package:flutter_reactive_ble/flutter_reactive_ble.dart';
import 'package:universal_ble/universal_ble.dart';
import 'package:permission_handler/permission_handler.dart';
import 'package:wakelock_plus/wakelock_plus.dart';
import '../../domain/entities/bluetooth_device_info.dart';
import '../../core/constants/bluetooth_constants.dart';

/// BLE Data Source for cross-platform P2P communication
/// Supports iOS-iOS, iOS-Android, and Android-Android connections
class BleDataSource {
  final FlutterReactiveBle _ble = FlutterReactiveBle();
  final String appPrefix;

  // GATT Service and Characteristic UUIDs
  static const String chatServiceUuid = '0000FFF0-0000-1000-8000-00805F9B34FB';
  static const String messageCharUuid = '0000FFF1-0000-1000-8000-00805F9B34FB';
  static const String roomCodeCharUuid = '0000FFF2-0000-1000-8000-00805F9B34FB';

  String? _connectedDeviceId;
  String? _hostRoomCode;
  bool _isHost = false;
  String? _currentUserName;

  // Stream subscriptions
  StreamSubscription? _scanSubscription;
  StreamSubscription? _connectionSubscription;
  StreamSubscription? _characteristicSubscription;
  StreamSubscription? _peripheralSubscription;

  // Periodically prunes stale rooms from the discovered list while
  // discovery is active — see BluetoothConstants.rescanInterval.
  Timer? _rescanTimer;

  // Stream controllers
  final StreamController<Map<String, dynamic>> _dataController =
      StreamController<Map<String, dynamic>>.broadcast();

  final StreamController<List<BluetoothDeviceInfo>> _devicesController =
      StreamController<List<BluetoothDeviceInfo>>.broadcast();

  final StreamController<ConnectionRequest> _connectionRequestController =
      StreamController<ConnectionRequest>.broadcast();

  // Discovered devices
  final Map<String, BluetoothDeviceInfo> _discoveredDevices = {};

  // Message chunking
  final Map<String, List<int>> _messageChunks = {};

  // Write request buffer for chunked messages from iOS
  final Map<String, List<int>> _writeRequestBuffer = {};

  // Notification buffer for chunked notifications from Android
  final Map<String, List<int>> _notificationBuffer = {};

  Future<void> _sendQueue = Future.value();

  /// Constructor with required app prefix to avoid conflicts between different apps
  BleDataSource({required this.appPrefix});

  // Streams
  Stream<Map<String, dynamic>> get incomingDataStream => _dataController.stream;
  Stream<List<BluetoothDeviceInfo>> get devicesStream =>
      _devicesController.stream;
  Stream<ConnectionRequest> get connectionRequestStream =>
      _connectionRequestController.stream;
  String? get hostRoomCode => _hostRoomCode;

  bool _permissionsPermanentlyDenied = false;

  /// Set by the last [requestPermissions]: Android only reports a permanent
  /// refusal in answer to a request, not when the status is read later.
  bool get permissionsPermanentlyDenied => _permissionsPermanentlyDenied;

  Future<bool> openPermissionSettings() => openAppSettings();

  /// Request necessary Bluetooth permissions
  Future<bool> requestPermissions() async {
    debugPrint('🔐 BLE: Requesting Bluetooth permissions...');

    if (Platform.isAndroid) {
      debugPrint('🔐 BLE: Platform: Android');
      // Android 12+ requires specific Bluetooth permissions (not the old BLUETOOTH permission)
      final permissions = await [
        Permission.location,
        // Permission.bluetooth is deprecated on Android 12+, don't request it
        Permission.bluetoothScan,
        Permission.bluetoothConnect,
        Permission.bluetoothAdvertise,
      ].request();

      final granted = permissions.values.every(
        (status) => status.isGranted || status.isLimited,
      );

      _permissionsPermanentlyDenied =
          permissions.values.any((status) => status.isPermanentlyDenied);

      debugPrint('🔐 BLE: Permissions granted: $granted');
      permissions.forEach((permission, status) {
        final statusStr = status.toString();
        final emoji = (status.isGranted || status.isLimited) ? '✅' : '❌';
        debugPrint('  $emoji ${permission.toString()}: $statusStr');
      });

      // Log denied permissions specifically
      if (!granted) {
        debugPrint('⚠️ BLE: DENIED PERMISSIONS:');
        permissions.forEach((permission, status) {
          if (!status.isGranted && !status.isLimited) {
            debugPrint(
              '  ❌ ${permission.toString()} - Status: ${status.toString()}',
            );
          }
        });
      }

      return granted;
    } else if (Platform.isIOS) {
      debugPrint('🔐 BLE: Platform: iOS');
      // On iOS, the underlying BLE library handles permissions natively when scanning/advertising
      // Calling permission_handler often returns permanentlyDenied incorrectly if the app was just installed via flutter test
      return true;
    }
    return false;
  }

  /// Get device name
  Future<String> getDeviceName() async {
    if (Platform.isAndroid) {
      return 'Android Device';
    } else if (Platform.isIOS) {
      return 'iPhone';
    }
    return 'Unknown Device';
  }

  /// Start advertising as host (BLE Peripheral mode with GATT server)
  /// Creates GATT service with message and room code characteristics
  Future<void> startAdvertising(String roomCode, String userName) async {
    try {
      _isHost = true;
      _hostRoomCode = roomCode;
      _currentUserName = userName;

      // iOS only broadcasts the peripheral's custom local name while the
      // app is genuinely foregrounded — if the screen locks or the app
      // loses focus even briefly, CoreBluetooth silently drops the local
      // name from the advertisement and falls back to advertising nothing
      // useful, which made the host invisible to guests scanning by name.
      // Keeping the screen awake for the duration of hosting prevents that.
      await WakelockPlus.enable();

      debugPrint('📡 BLE: ========== STARTING GATT SERVER ==========');
      debugPrint('📡 BLE: Room Code: $roomCode');
      debugPrint('📡 BLE: User Name: $userName');
      debugPrint('📡 BLE: Service UUID: $chatServiceUuid');

      // Stop any existing advertising session first
      try {
        debugPrint('📡 BLE: Stopping any existing advertising...');
        await UniversalBlePeripheral.stopAdvertising();
        await UniversalBlePeripheral.clearServices();
        debugPrint('✅ BLE: Cleared previous advertising session');
      } catch (e) {
        debugPrint('⚠️ BLE: No previous session to clear: $e');
      }

      // Initialize BLE Peripheral
      debugPrint('📡 BLE: Initializing BLE Peripheral...');
      final caps = await UniversalBlePeripheral.getCapabilities();
      if (!caps.supportsPeripheralMode) {
        throw Exception('Peripheral mode not supported on this device');
      }

      // Wait for the native CBPeripheralManager to actually reach the
      // `.poweredOn` state before adding the service. On iOS, universal_ble
      // lazily creates the CBPeripheralManager on first use and immediately
      // calls `add(service)` on it — but CoreBluetooth requires the manager
      // to be poweredOn before `add()` is meaningful. If called too early
      // (manager still `.unknown`/`.resetting` while settling in), iOS
      // silently drops the request and NEVER calls the didAdd delegate
      // callback — no error, no success, forever. That's the actual root
      // cause of the "Service add timed out" failures we've been hitting:
      // no Dart-side timeout duration can fix a native callback that's
      // never coming. Polling here until the manager reports ready avoids
      // ever issuing `addService` into that dead state.
      debugPrint('📡 BLE: Waiting for peripheral manager to be ready...');
      for (var i = 0; i < 50; i++) {
        final state = await UniversalBlePeripheral.getAvailabilityState();
        if (state == PeripheralReadinessState.ready) {
          debugPrint('✅ BLE: Peripheral manager is ready (after ${i * 100}ms)');
          break;
        }
        if (state == PeripheralReadinessState.unsupported ||
            state == PeripheralReadinessState.unauthorized) {
          throw Exception('BLE peripheral mode unavailable: $state');
        }
        await Future.delayed(const Duration(milliseconds: 100));
      }

      // Add GATT service with characteristics. universal_ble's default
      // addService timeout is only 5 seconds (it waits for the native
      // didAdd-service confirmation via a Dart stream, then synthesizes
      // "Service add timed out" if nothing arrives in time) — too tight
      // under real device load (e.g. Xcode/devicectl attached during
      // testing, or the peripheral manager settling after a recent
      // stop/clear), where CoreBluetooth's actual completion can just be
      // slower without ever truly hanging. Give it more headroom.
      debugPrint('📡 BLE: Adding GATT service...');
      await UniversalBlePeripheral.addService(
        BlePeripheralService(
          uuid: chatServiceUuid,
          primary: true,
          characteristics: [
            // Message characteristic (read, writeWithoutResponse, notify)
            BlePeripheralCharacteristic(
              uuid: messageCharUuid,
              properties: [
                CharacteristicProperty.read,
                CharacteristicProperty.writeWithoutResponse,
                CharacteristicProperty.notify,
              ],
              value: null,
              permissions: [
                PeripheralAttributePermission.readable,
                PeripheralAttributePermission.writeable,
              ],
            ),
            // Room code characteristic (read only)
            BlePeripheralCharacteristic(
              uuid: roomCodeCharUuid,
              properties: [CharacteristicProperty.read],
              value: Uint8List.fromList(utf8.encode(roomCode)),
              permissions: [PeripheralAttributePermission.readable],
            ),
          ],
        ),
        timeout: const Duration(seconds: 20),
      );

      // Set up callbacks for incoming connections and messages
      debugPrint('📡 BLE: Setting up callbacks...');

      UniversalBlePeripheral.setWriteRequestHandlers(_onWriteRequest);
      _peripheralSubscription?.cancel();
      _peripheralSubscription = UniversalBlePeripheral.characteristicSubscriptionStream.listen(
        _onSubscriptionChange,
      );

      // Wait for GATT server to be fully initialized
      debugPrint('⏳ BLE: Waiting for GATT server to be fully ready...');
      await Future.delayed(const Duration(milliseconds: 500));
      debugPrint('✅ BLE: GATT server is ready');

      // Start advertising. Deliberately NOT including the service UUID
      // here (services: []) — a 128-bit UUID (18 bytes w/ header) plus this
      // local name (~21 bytes w/ header) plus the mandatory flags structure
      // (3 bytes) adds up to ~42 bytes, over the legacy 31-byte BLE
      // advertising payload limit that iOS's public CBPeripheralManager API
      // is still bound by (no extended-advertising support there), so one
      // of the two gets silently dropped from the actual over-the-air
      // packet. Since discovery matches purely on the local name (see
      // _extractRoomCode — the service UUID isn't needed until AFTER
      // connection, for normal GATT characteristic lookup), dropping it
      // from the advertisement is safe and leaves room for the name to
      // reliably survive on both platforms.
      debugPrint('📡 BLE: Starting advertising...');
      debugPrint('📡 BLE: Room Code to advertise: $roomCode');
      debugPrint('📡 BLE: Device Name to advertise: $appPrefix-$roomCode');
      await UniversalBlePeripheral.startAdvertising(
        services: [],
        localName: '$appPrefix-$roomCode',
      );

      debugPrint('✅ BLE: GATT server started successfully!');
      debugPrint('📡 BLE: Advertising as: $appPrefix-$roomCode');
      debugPrint('📡 BLE: Host is now discoverable');
    } catch (e, stackTrace) {
      debugPrint('❌ BLE: Error starting GATT server: $e');
      debugPrint('❌ BLE: Stack trace: $stackTrace');
      await WakelockPlus.disable();
      throw Exception('Failed to start GATT server: $e');
    }
  }

  // When each currently-listed room was last (re-)seen advertising. The
  // underlying scan stream is left running continuously — flutter_reactive_ble
  // forwards every raw platform scan result with no dedup, so a room that's
  // still around keeps refreshing its own entry here on its own. The
  // periodic timer in startDiscovery only prunes entries that stop updating
  // (host closed the room / went out of range), it never restarts the scan
  // itself: on Android, rapidly stopping and restarting a BLE scan gets
  // silently throttled by the OS after a handful of cycles, and this same
  // plugin adds a deliberate delay after every scan cancellation — both of
  // which would make the "join room" list flaky rather than more accurate.
  final Map<String, DateTime> _lastSeenAt = {};

  /// Start discovery (BLE Central mode - scanning)
  Future<void> startDiscovery(String userName) async {
    try {
      _isHost = false;
      _currentUserName = userName;
      _discoveredDevices.clear();
      _lastSeenAt.clear();

      debugPrint('🔍 BLE: ========== STARTING DISCOVERY ==========');
      debugPrint('🔍 BLE: User Name: $userName');
      debugPrint(
        '🔍 BLE: Scanning all BLE devices, filtering by local name prefix: $appPrefix-',
      );
      debugPrint('🔍 BLE: Scan mode: lowLatency');

      // Cancel any existing scan first (iOS requirement)
      if (_scanSubscription != null) {
        debugPrint('🔍 BLE: Canceling existing scan subscription');
        await _scanSubscription?.cancel();
        _scanSubscription = null;
        // Small delay to ensure iOS BLE stack is ready
        await Future.delayed(const Duration(milliseconds: 100));
      }

      // Scan for ALL nearby BLE devices rather than filtering by our
      // service UUID here. iOS peripheral advertising (see
      // UniversalBlePeripheral.startAdvertising in startAdvertising above)
      // packs both the service UUID (16 bytes) and the local name into one
      // advertisement — together with the mandatory flags structure that
      // exceeds the legacy 31-byte BLE advertising payload limit, and
      // CoreBluetooth is known to unreliably include/drop custom 128-bit
      // service UUIDs from the actual over-the-air packet when that
      // happens. A service-UUID scan filter on the OTHER device then never
      // matches an iOS-hosted room at all. _extractRoomCode() below already
      // matches on the advertised local name ("$appPrefix-$roomCode"),
      // which iOS does reliably advertise, so that's used as the sole
      // filter instead.
      _scanSubscription = _ble
          .scanForDevices(
            withServices: [],
            scanMode: ScanMode.lowLatency,
          )
          .listen(
            (device) {
              debugPrint('🔍 BLE: ========== DEVICE FOUND ==========');
              debugPrint('🔍 BLE: Device ID: ${device.id}');
              debugPrint('🔍 BLE: Device Name: ${device.name}');
              debugPrint('🔍 BLE: RSSI: ${device.rssi}');
              debugPrint(
                '🔍 BLE: Manufacturer Data: ${device.manufacturerData}',
              );
              debugPrint('🔍 BLE: Service Data: ${device.serviceData}');

              // Extract room code from manufacturer data or service data
              final roomCode = _extractRoomCode(device);
              debugPrint('🔍 BLE: Extracted room code: $roomCode');

              if (roomCode != null) {
                final deviceInfo = BluetoothDeviceInfo(
                  id: device.id,
                  name: '$appPrefix-$roomCode',
                  rssi: device.rssi,
                );

                _lastSeenAt[device.id] = DateTime.now();
                _discoveredDevices[device.id] = deviceInfo;
                debugPrint('✅ BLE: Added device to list: ${deviceInfo.name}');
                debugPrint(
                  '🔍 BLE: Total devices discovered: ${_discoveredDevices.length}',
                );

                _devicesController.add(_discoveredDevices.values.toList());
              } else {
                debugPrint('⚠️ BLE: Skipping device - no room code found');
              }
            },
            onError: (error) {
              debugPrint('❌ BLE: Scan error: $error');
            },
          );

      debugPrint('✅ BLE: Discovery started successfully');

      // Every rescanInterval, drop rooms that haven't refreshed their
      // last-seen timestamp within the last two intervals — they've
      // stopped advertising (host closed the room / moved out of range).
      // Rooms still advertising keep updating _lastSeenAt on their own via
      // the still-running scan above, so they're left untouched and the
      // visible list never flashes empty on a refresh.
      _rescanTimer?.cancel();
      _rescanTimer = Timer.periodic(BluetoothConstants.rescanInterval, (_) {
        final cutoff = DateTime.now()
            .subtract(BluetoothConstants.rescanInterval * 2);
        final staleIds = _discoveredDevices.keys
            .where((id) =>
                (_lastSeenAt[id] ?? DateTime.fromMillisecondsSinceEpoch(0))
                    .isBefore(cutoff))
            .toList();
        if (staleIds.isEmpty) return;
        for (final id in staleIds) {
          final removed = _discoveredDevices.remove(id);
          _lastSeenAt.remove(id);
          debugPrint('🔍 BLE: Pruning stale room: ${removed?.name}');
        }
        _devicesController.add(_discoveredDevices.values.toList());
      });
    } catch (e, stackTrace) {
      debugPrint('❌ BLE: Failed to start discovery: $e');
      debugPrint('❌ BLE: Stack trace: $stackTrace');
      throw Exception('Failed to start discovery: $e');
    }
  }

  /// Extract room code from scan result. Only trusts the advertised local
  /// name (`appPrefix-XXXX`) — our own host never sets custom manufacturer
  /// or service data, so those fields belong to whatever unrelated BLE
  /// device happens to be nearby (phones, headphones, laptops'
  /// Continuity/proximity beacons, etc.) and must NOT be treated as a
  /// signal, or every ambient device in range shows up as a fake room.
  String? _extractRoomCode(DiscoveredDevice device) {
    if (device.name.isEmpty) return null;
    try {
      final expectedPrefix = '$appPrefix-';
      if (device.name.startsWith(expectedPrefix)) {
        final roomCode = device.name.substring(expectedPrefix.length);
        if (roomCode.isNotEmpty) {
          debugPrint(
            '🔍 BLE: Extracted room code from device name: $roomCode',
          );
          return roomCode;
        }
      }
    } catch (e) {
      debugPrint('❌ BLE: Error extracting room code from device name: $e');
    }
    return null;
  }

  /// Stop advertising
  Future<void> stopAdvertising() async {
    try {
      await UniversalBlePeripheral.stopAdvertising();
      await UniversalBlePeripheral.clearServices();
      _peripheralSubscription?.cancel();
      _hostRoomCode = null;
      await WakelockPlus.disable();
      debugPrint('✅ BLE: Stopped advertising and cleared services');
    } catch (e) {
      debugPrint('❌ BLE: Error stopping advertising: $e');
    }
  }

  /// Handle incoming write requests from guest (host side)
  PeripheralWriteRequestResult _onWriteRequest(
    String deviceId,
    String characteristicId,
    int offset,
    Uint8List? value,
  ) {
    if (value == null) {
      debugPrint('⚠️ BLE: Received null write value from $deviceId');
      return PeripheralWriteRequestResult();
    }

    if (characteristicId.toUpperCase() == messageCharUuid.toUpperCase()) {
      try {
        // Buffer the incoming data. Deliberately silent per-chunk (this runs
        // ~60x per board-state message): logging here previously produced
        // enough synchronous debugPrint volume on physical hardware to
        // visibly delay/lose other output, including test-framework
        // failure traces.
        final bufferKey = deviceId;
        _writeRequestBuffer[bufferKey] ??= [];
        _writeRequestBuffer[bufferKey]!.addAll(value);

        // Try to decode and split by newlines
        try {
          final bufferedData = _writeRequestBuffer[bufferKey]!;
          final fullString = utf8.decode(bufferedData);

          // Check if we have complete messages (ending with newline)
          if (fullString.contains('\n')) {
            final messages = fullString.split('\n');
            debugPrint('📨 BLE: Found ${messages.length} parts after split');

            // Process all complete messages (all but the last, which might be incomplete)
            for (int i = 0; i < messages.length - 1; i++) {
              final message = messages[i].trim();
              if (message.isNotEmpty) {
                debugPrint('✅ BLE: Processing complete message: $message');

                try {
                  // Parse and emit the message directly (not wrapped)
                  final parsed = jsonDecode(message) as Map<String, dynamic>;
                  _dataController.add(parsed);
                  debugPrint('✅ BLE: Message emitted successfully');
                } catch (e) {
                  debugPrint('❌ BLE: Failed to parse message: $e');
                }
              }
            }

            // Keep the incomplete part in buffer
            final lastPart = messages.last;
            if (lastPart.isEmpty) {
              // All messages were complete, clear buffer
              _writeRequestBuffer.remove(bufferKey);
              debugPrint('🧹 BLE: All messages processed, buffer cleared');
            } else {
              // Keep incomplete part for next chunk
              _writeRequestBuffer[bufferKey] = utf8.encode(lastPart);
              debugPrint(
                '⏳ BLE: Kept incomplete part (${lastPart.length} chars) for next chunk',
              );
            }
          }
          // else: no complete message yet, keep buffering silently — this
          // branch runs on nearly every chunk of a multi-chunk message, so
          // it deliberately does not log (see note above).

          return PeripheralWriteRequestResult(); // Success
        } catch (e) {
          debugPrint('❌ BLE: Error processing buffer: $e');
          // Clear buffer on error
          _writeRequestBuffer.remove(deviceId);
          return PeripheralWriteRequestResult(); // Error
        }
      } catch (e) {
        debugPrint('❌ BLE: Error processing write request: $e');
        // Clear buffer on error
        _writeRequestBuffer.remove(deviceId);
        return PeripheralWriteRequestResult(); // Error
      }
    }

    return PeripheralWriteRequestResult(); // Success for other characteristics
  }

  /// Handle guest subscription changes (connection established)
  void _onSubscriptionChange(BlePeripheralCharacteristicSubscriptionChanged event) {
    String deviceId = event.deviceId;
    String characteristicId = event.characteristicId;
    bool isSubscribed = event.isSubscribed;
    String? name = event.name;
    debugPrint('🔔 BLE: ========== SUBSCRIPTION CHANGE ==========');
    debugPrint('🔔 BLE: Device: $deviceId');
    debugPrint('🔔 BLE: Characteristic: $characteristicId');
    debugPrint('🔔 BLE: Subscribed: $isSubscribed');
    debugPrint('🔔 BLE: Name: $name');

    if (characteristicId.toUpperCase() == messageCharUuid.toUpperCase()) {
      if (isSubscribed) {
        _connectedDeviceId = deviceId;

        // Host-side: Guest has subscribed, emit connection accepted
        if (_isHost) {
          // Use the current room code to construct the device name
          // instead of relying on the potentially cached 'name' parameter
          final deviceName = '$appPrefix-$_hostRoomCode';

          debugPrint('✅ BLE: Guest connected and subscribed (Host side)');
          debugPrint('📤 BLE: Emitting connection_accepted event to stream');
          debugPrint('📤 BLE: Partner name: $deviceName');
          debugPrint('📤 BLE: Device ID: $deviceId');
          debugPrint('📤 BLE: Current room code: $_hostRoomCode');

          _dataController.add({
            'type': 'connection_accepted',
            'userName': deviceName,
            'deviceId': deviceId,
          });

          debugPrint('✅ BLE: connection_accepted event emitted successfully');
        } else {
          // Guest-side: Should not happen, but handle it
          _onDeviceConnected(deviceId);
        }

        debugPrint('✅ BLE: Guest connected and subscribed');
      } else {
        _onDeviceDisconnected(deviceId);
        debugPrint('⚠️ BLE: Guest unsubscribed');
      }
    }
  }

  /// Stop discovery
  Future<void> stopDiscovery() async {
    try {
      _rescanTimer?.cancel();
      _rescanTimer = null;
      await _scanSubscription?.cancel();
      _scanSubscription = null;
      _discoveredDevices.clear();
      _lastSeenAt.clear();
      debugPrint('BLE: Stopped discovery');
    } catch (e) {
      debugPrint('BLE: Error stopping discovery: $e');
    }
  }

  /// Request connection to a device
  Future<void> requestConnection(String deviceId, String userName) async {
    try {
      debugPrint('🔗 BLE: ========== REQUESTING CONNECTION ==========');
      debugPrint('🔗 BLE: Device ID: $deviceId');
      debugPrint('🔗 BLE: User Name: $userName');
      debugPrint('🔗 BLE: Timeout: ${BluetoothConstants.connectionTimeout}');

      if (Platform.isIOS) {
      } else {
        // Cancel any existing connection subscription to prevent conflicts
        if (_connectionSubscription != null) {
          debugPrint('🔗 BLE: Canceling previous connection subscription...');
          await _connectionSubscription?.cancel();
          _connectionSubscription = null;
          debugPrint('✅ BLE: Previous connection subscription canceled');
        }
      }

      // Connect to the device
      debugPrint('🔗 BLE: Creating connection subscription...');
      _connectionSubscription = _ble
          .connectToDevice(
            id: deviceId,
            connectionTimeout: BluetoothConstants.connectionTimeout,
          )
          .listen(
            (connectionState) async {
              debugPrint(
                '🔗 BLE: Connection state changed: ${connectionState.connectionState}',
              );
              debugPrint('🔗 BLE: Device ID: ${connectionState.deviceId}');
              debugPrint('🔗 BLE: Failure: ${connectionState.failure}');

              if (connectionState.connectionState ==
                  DeviceConnectionState.connected) {
                debugPrint('✅ BLE: Device connected successfully!');
                _connectedDeviceId = deviceId;

                // Wrap in try-catch to prevent errors from cancelling connection
                try {
                  debugPrint('🔧 BLE: About to call _onDeviceConnected');
                  await _onDeviceConnected(deviceId);
                  debugPrint(
                    '✅ BLE: _onDeviceConnected completed successfully',
                  );
                } catch (e, stackTrace) {
                  debugPrint('❌ BLE: Error in _onDeviceConnected: $e');
                  debugPrint('❌ BLE: Stack trace: $stackTrace');
                  // Don't rethrow - we want to keep the connection alive
                }
              } else if (connectionState.connectionState ==
                  DeviceConnectionState.disconnected) {
                debugPrint('⚠️ BLE: Device disconnected');
                _onDeviceDisconnected(deviceId);
              } else if (connectionState.connectionState ==
                  DeviceConnectionState.connecting) {
                debugPrint('🔗 BLE: Connecting...');
              }
            },
            onError: (error) {
              debugPrint('❌ BLE: Connection stream error: $error');
              _dataController.add({
                'type': 'connection_failed',
                'deviceId': deviceId,
              });
            },
            onDone: () {
              debugPrint('⚠️ BLE: Connection stream completed (onDone called)');
              debugPrint(
                '⚠️ BLE: This should NOT happen during active connection',
              );
            },
            cancelOnError: false, // Don't cancel subscription on errors
          );

      debugPrint('✅ BLE: Connection subscription created successfully');
    } catch (e, stackTrace) {
      debugPrint('❌ BLE: Failed to request connection: $e');
      debugPrint('❌ BLE: Stack trace: $stackTrace');
      throw Exception('Failed to request connection: $e');
    }
  }

  /// Handle device connected
  Future<void> _onDeviceConnected(String deviceId) async {
    try {
      debugPrint('✅ BLE: Device connected: $deviceId');

      // Wait a bit for the GATT server to be fully ready
      debugPrint('⏳ BLE: Waiting for GATT server to be ready...');
      await Future.delayed(const Duration(milliseconds: 500));
      debugPrint('✅ BLE: GATT server should be ready now');

      // Android caches a remote peripheral's GATT service table keyed by
      // MAC address and normally never re-fetches it unless the peripheral
      // sends a "Service Changed" indication (which our CBPeripheralManager
      // server doesn't implement). Across repeated test/dev runs against
      // the same physical host device, Android had cached a stale profile
      // from an earlier connection where our custom chat service wasn't
      // present yet (e.g. before GATT server setup succeeded) — every
      // subsequent discoverAllServices() call just replayed that stale
      // cache, never seeing the service that's actually live now. Clearing
      // it first (Android-only; iOS has no such cache to clear) forces a
      // fresh over-the-air discovery.
      if (Platform.isAndroid) {
        try {
          debugPrint('🧹 BLE: Clearing stale GATT cache before discovery...');
          await _ble.clearGattCache(deviceId);
        } catch (e) {
          debugPrint('⚠️ BLE: clearGattCache failed (continuing anyway): $e');
        }
      }

      // Discover services
      debugPrint('🔍 BLE: Starting service discovery...');
      await _ble.discoverAllServices(deviceId);
      final services = await _ble.getDiscoveredServices(deviceId);
      debugPrint('✅ BLE: Discovered ${services.length} services');

      // Log all discovered services for debugging
      debugPrint('📋 BLE: Discovered services:');
      for (final service in services) {
        debugPrint('  - Service UUID: ${service.id}');
      }

      // Find our chat service - use exact UUID match
      debugPrint(
        '🔍 BLE: Looking for chat service: ${BluetoothConstants.chatServiceUuid}',
      );

      final targetUuid = BluetoothConstants.chatServiceUuid.toUpperCase();
      final chatService = services.firstWhere((service) {
        if (Platform.isIOS) {
          // Compare UUIDs in uppercase to handle both short (fff0) and long (0000fff0-...) formats
          final serviceUuidStr = service.id.toString().toUpperCase();
          final targetUuidStr = BluetoothConstants.chatServiceUuid
              .toUpperCase();

          // Check if the service UUID contains the target UUID (handles short vs long format)
          return serviceUuidStr.contains(
                targetUuidStr.replaceAll('-', '').substring(0, 4),
              ) ||
              targetUuidStr.contains(serviceUuidStr.replaceAll('-', ''));
        } else {
          final serviceUuid = service.id.toString().toUpperCase();
          debugPrint('  🔍 BLE: Checking service: $serviceUuid');
          // Exact match on the full UUID
          return serviceUuid == targetUuid;
        }
      }, orElse: () => throw Exception('Chat service not found: $targetUuid'));

      debugPrint('✅ BLE: Found chat service');

      // Subscribe to message characteristic for incoming messages
      debugPrint('📝 BLE: Creating QualifiedCharacteristic for subscription');
      debugPrint('📝 BLE: Service ID: ${chatService.id}');
      debugPrint('📝 BLE: Characteristic ID: $messageCharUuid');
      debugPrint('📝 BLE: Device ID: $deviceId');

      final messageCharacteristic = QualifiedCharacteristic(
        serviceId: chatService.id,
        characteristicId: Uuid.parse(messageCharUuid),
        deviceId: deviceId,
      );

      debugPrint('✅ BLE: QualifiedCharacteristic created successfully');
      debugPrint('📡 BLE: Attempting to subscribe to characteristic...');

      _characteristicSubscription = _ble
          .subscribeToCharacteristic(messageCharacteristic)
          .listen(
            (data) {
              // Deliberately terse: this fires once per ~20-byte chunk, and
              // a fuller per-chunk dump here previously produced enough
              // synchronous debugPrint volume to visibly delay/lose other
              // output (including test-framework failure traces) on
              // physical hardware over a long match.
              debugPrint('📨 BLE: Received ${data.length} bytes from $deviceId');
              _handleIncomingData(data);
            },
            onError: (error) {
              debugPrint('❌ BLE: Subscription error: $error');
              _dataController.add({
                'type': 'connection_failed',
                'deviceId': deviceId,
              });
            },
            onDone: () {
              debugPrint('⚠️ BLE: Subscription stream closed');
            },
          );

      debugPrint('✅ BLE: Subscription established successfully');

      // Send connection accepted message
      debugPrint('📤 BLE: Emitting connection_accepted event');
      _dataController.add({
        'type': 'connection_accepted',
        'userName': _currentUserName,
      });
      debugPrint('✅ BLE: connection_accepted event emitted');
    } catch (e, stackTrace) {
      debugPrint('❌ BLE: Error in _onDeviceConnected: $e');
      debugPrint('❌ BLE: Stack trace: $stackTrace');
      // A connection that gets this far (GATT link established) but can't
      // find our chat service is not a transient glitch — it means we
      // connected to a peer that isn't actually running our host (e.g. a
      // stale/ghost advertisement Android's BLE stack kept reporting as
      // "seen" long after the real peripheral behind it stopped). Retrying
      // the same device ID would just fail again identically, so drop it
      // from the discovered-rooms list — that both stops it from being
      // picked again and lets a real remaining candidate take its place.
      _discoveredDevices.remove(deviceId);
      _lastSeenAt.remove(deviceId);
      _devicesController.add(_discoveredDevices.values.toList());
      await disconnect();
      _dataController.add({'type': 'connection_failed', 'deviceId': deviceId});
    }
  }

  /// Handle device disconnected
  void _onDeviceDisconnected(String deviceId) {
    debugPrint('BLE: Device disconnected: $deviceId');
    _connectedDeviceId = null;
    _dataController.add({'type': 'disconnected', 'deviceId': deviceId});
  }

  /// Handle incoming data from characteristic (notifications from Android to iOS)
  void _handleIncomingData(List<int> data) {
    try {
      // Check if this is a chunked message with 0xFF header
      if (data.length > 2 && data[0] == 0xFF) {
        // Chunked message format: [0xFF, chunkIndex, totalChunks, ...data]
        final chunkIndex = data[1];
        final totalChunks = data[2];
        final chunkData = data.sublist(3);

        final key = '$_connectedDeviceId-$totalChunks';
        _messageChunks[key] ??= [];
        _messageChunks[key]!.addAll(chunkData);

        // Check if we have all chunks
        if (chunkIndex == totalChunks - 1) {
          final completeData = _messageChunks[key]!;
          _messageChunks.remove(key);
          _processCompleteMessage(completeData);
        }
      } else {
        // Notification data - buffer using newline delimiter (same as write requests).
        // Deliberately silent per-chunk (this runs ~60x per board-state
        // message): logging here previously produced enough synchronous
        // debugPrint volume on physical hardware to visibly delay/lose
        // other output, including test-framework failure traces.
        final bufferKey = _connectedDeviceId ?? 'unknown';
        _notificationBuffer[bufferKey] ??= [];
        _notificationBuffer[bufferKey]!.addAll(data);

        // Try to decode and split by newlines
        try {
          final bufferedData = _notificationBuffer[bufferKey]!;
          final fullString = utf8.decode(bufferedData);

          // Check if we have complete messages (ending with newline)
          if (fullString.contains('\n')) {
            final messages = fullString.split('\n');
            debugPrint('📨 BLE: Found ${messages.length} parts after split');

            // Process all complete messages (all but the last, which might be incomplete)
            for (int i = 0; i < messages.length - 1; i++) {
              final message = messages[i].trim();
              if (message.isNotEmpty) {
                debugPrint(
                  '✅ BLE: Processing complete notification message: $message',
                );

                try {
                  // Parse and emit the message
                  final parsed = jsonDecode(message);
                  _dataController.add(parsed);
                  debugPrint(
                    '✅ BLE: Notification message emitted successfully',
                  );
                } catch (e) {
                  debugPrint('❌ BLE: Failed to parse notification message: $e');
                }
              }
            }

            // Keep the incomplete part in buffer
            final lastPart = messages.last;
            if (lastPart.isEmpty) {
              // All messages were complete, clear buffer
              _notificationBuffer.remove(bufferKey);
              debugPrint(
                '🧹 BLE: All notification messages processed, buffer cleared',
              );
            } else {
              // Keep incomplete part for next chunk
              _notificationBuffer[bufferKey] = utf8.encode(lastPart);
              debugPrint(
                '⏳ BLE: Kept incomplete notification part (${lastPart.length} chars) for next chunk',
              );
            }
          }
          // else: no complete message yet, keep buffering silently — this
          // branch runs on nearly every chunk of a multi-chunk message, so
          // it deliberately does not log (see note above).
        } catch (e) {
          debugPrint('❌ BLE: Error processing notification buffer: $e');
          // Clear buffer on error
          _notificationBuffer.remove(bufferKey);
        }
      }
    } catch (e) {
      debugPrint('BLE: Error handling incoming data: $e');
    }
  }

  /// Process complete message
  void _processCompleteMessage(List<int> data) {
    try {
      final jsonString = utf8.decode(data);
      final Map<String, dynamic> message = jsonDecode(jsonString);
      _dataController.add(message);
    } catch (e) {
      debugPrint('BLE: Error processing message: $e');
    }
  }

  /// Accept connection (for host)
  Future<void> acceptConnection(String deviceId) async {
    try {
      debugPrint('BLE: Accepting connection from: $deviceId');
      // In BLE, connection is already established
      // This is more of a logical accept
      _connectedDeviceId = deviceId;
    } catch (e) {
      throw Exception('Failed to accept connection: $e');
    }
  }

  /// Reject connection (for host)
  Future<void> rejectConnection(String deviceId) async {
    try {
      debugPrint('BLE: Rejecting connection from: $deviceId');
      await disconnect();
    } catch (e) {
      throw Exception('Failed to reject connection: $e');
    }
  }

  /// Send data to connected device
  Future<void> sendData(Map<String, dynamic> data) async {
    if (_connectedDeviceId == null) {
      // The connection can legitimately drop/reset between when a caller
      // decides to send and when this actually runs (e.g. queued behind an
      // in-flight chunked send, or the local side just reset/left). No
      // caller in this package currently reacts to this by catching an
      // exception — treat it as a harmless no-op rather than an uncaught
      // crash.
      debugPrint('⚠️ BLE: sendData skipped — not connected to any device');
      return;
    }

    final completer = Completer<void>();
    final oldQueue = _sendQueue;
    _sendQueue = completer.future;

    await oldQueue;

    try {
      debugPrint('📤 BLE: sendData called with: $data');
      final jsonString = jsonEncode(data);
      debugPrint('📤 BLE: JSON encoded: $jsonString');
      // Add newline delimiter to separate messages
      final messageWithDelimiter = '$jsonString\n';
      final bytes = utf8.encode(messageWithDelimiter);

      debugPrint(
        '📤 BLE: Sending message with delimiter (${bytes.length} bytes)',
      );
      debugPrint('📤 BLE: First 50 bytes: ${bytes.take(50).toList()}');
      debugPrint(
        '📤 BLE: Last 10 bytes: ${bytes.skip(bytes.length >= 10 ? bytes.length - 10 : 0).toList()}',
      );

      // Check if we need to chunk the message
      if (bytes.length > BluetoothConstants.chunkSize) {
        await _sendChunkedMessage(bytes);
      } else {
        await _sendSingleMessage(bytes);
      }
    } catch (e) {
      // The connection can drop between the Dart-side _connectedDeviceId
      // null check above and the native BLE call actually running (or
      // mid-way through a multi-chunk send) — the OS-level connection state
      // and this class's tracked state are never perfectly in sync. No
      // caller of sendData/sendMessage in this codebase catches its
      // exceptions, so every one of these has only ever surfaced as an
      // uncaught crash rather than being handled — log and treat it as a
      // failed-to-deliver send rather than an app-crashing error.
      debugPrint('⚠️ BLE: sendData failed (connection likely dropped): $e');
    } finally {
      completer.complete();
    }
  }

  /// Send single message
  Future<void> _sendSingleMessage(List<int> bytes) async {
    if (_isHost) {
      // Android (Host) sending to iOS (Guest) via notification
      // Need to chunk notifications because iOS MTU is typically 20 bytes
      debugPrint('📤 BLE: Sending notification to iOS guest');
      debugPrint('📤 BLE: Device ID: $_connectedDeviceId');
      debugPrint('📤 BLE: Data length: ${bytes.length} bytes');

      const notificationChunkSize = 20; // iOS MTU limitation
      final totalChunks = (bytes.length / notificationChunkSize).ceil();

      debugPrint(
        '📤 BLE: Splitting into $totalChunks chunks of $notificationChunkSize bytes',
      );

      for (var i = 0; i < totalChunks; i++) {
        // The connection can legitimately drop/reset between chunks (the
        // whole message send is not atomic) — abort gracefully instead of
        // null-asserting into a crash if that happens mid-flight.
        final connectedDeviceId = _connectedDeviceId;
        if (connectedDeviceId == null) {
          debugPrint(
            '⚠️ BLE: Aborting send — no longer connected (sent $i/$totalChunks chunks)',
          );
          return;
        }

        final start = i * notificationChunkSize;
        final end = (start + notificationChunkSize > bytes.length)
            ? bytes.length
            : start + notificationChunkSize;
        final chunk = bytes.sublist(start, end);

        debugPrint(
          '📤 BLE: Sending chunk ${i + 1}/$totalChunks (${chunk.length} bytes)',
        );

        await UniversalBlePeripheral.updateCharacteristicValue(
          characteristicId: messageCharUuid,
          value: Uint8List.fromList(chunk),
          deviceId: connectedDeviceId,
        );

        // Small delay between chunks to ensure iOS receives them in order
        if (i < totalChunks - 1) {
          await Future.delayed(const Duration(milliseconds: 15));
        }
      }

      debugPrint('✅ BLE: All notification chunks sent successfully');
    } else {
      // iOS (Guest) sending to Android (Host) via write
      // Need to chunk writes because BLE has MTU limitations
      debugPrint('📤 BLE: Writing to Android host characteristic');
      debugPrint('📤 BLE: Data length: ${bytes.length} bytes');

      const writeChunkSize = 20; // BLE MTU limitation
      final totalChunks = (bytes.length / writeChunkSize).ceil();

      debugPrint(
        '📤 BLE: Splitting into $totalChunks chunks of $writeChunkSize bytes',
      );

      // The connection can legitimately drop/reset before or during this
      // send (the whole message send is not atomic) — abort gracefully
      // instead of null-asserting into a crash if that happens.
      final connectedDeviceId = _connectedDeviceId;
      if (connectedDeviceId == null) {
        debugPrint('⚠️ BLE: Aborting write — no longer connected');
        return;
      }

      // Use messageCharUuid (same as host's GATT server characteristic)
      final characteristic = QualifiedCharacteristic(
        serviceId: Uuid.parse(chatServiceUuid),
        characteristicId: Uuid.parse(messageCharUuid),
        deviceId: connectedDeviceId,
      );

      for (var i = 0; i < totalChunks; i++) {
        if (_connectedDeviceId == null) {
          debugPrint(
            '⚠️ BLE: Aborting write — no longer connected (sent $i/$totalChunks chunks)',
          );
          return;
        }

        final start = i * writeChunkSize;
        final end = (start + writeChunkSize > bytes.length)
            ? bytes.length
            : start + writeChunkSize;
        final chunk = bytes.sublist(start, end);

        debugPrint(
          '📤 BLE: Sending write chunk ${i + 1}/$totalChunks (${chunk.length} bytes)',
        );

        await _ble.writeCharacteristicWithoutResponse(
          characteristic,
          value: chunk,
        );

        // Small delay between chunks to ensure Android receives them in order
        if (i < totalChunks - 1) {
          await Future.delayed(const Duration(milliseconds: 15));
        }
      }

      debugPrint('✅ BLE: All write chunks sent successfully');
    }
  }

  /// Send chunked message
  Future<void> _sendChunkedMessage(List<int> bytes) async {
    final chunkSize =
        BluetoothConstants.chunkSize - 3; // Reserve 3 bytes for header
    final totalChunks = (bytes.length / chunkSize).ceil();

    for (var i = 0; i < totalChunks; i++) {
      final start = i * chunkSize;
      final end = (start + chunkSize > bytes.length)
          ? bytes.length
          : start + chunkSize;
      final chunk = bytes.sublist(start, end);

      // Add chunk header: [0xFF, chunkIndex, totalChunks, ...data]
      final chunkedData = [0xFF, i, totalChunks, ...chunk];

      await _sendSingleMessage(chunkedData);

      // Small delay between chunks
      await Future.delayed(const Duration(milliseconds: 15));
    }
  }

  /// Disconnect from current device
  Future<void> disconnect() async {
    try {
      debugPrint('🔌 BLE: Starting disconnect...');

      // Cancel subscriptions
      await _connectionSubscription?.cancel();
      await _characteristicSubscription?.cancel();
      _connectionSubscription = null;
      _characteristicSubscription = null;

      // Reset connection state
      _connectedDeviceId = null;

      // Reset host state if we were hosting
      if (_isHost) {
        debugPrint('🔌 BLE: Stopping advertising (was host)');
        await stopAdvertising();
        _isHost = false;
      }

      // Reset guest state if we were guest
      if (!_isHost) {
        debugPrint('🔌 BLE: Stopping discovery (was guest)');
        await stopDiscovery();
      }

      // Clear message chunks and write request buffer
      _messageChunks.clear();
      _writeRequestBuffer.clear();
      _notificationBuffer.clear();

      debugPrint('✅ BLE: Disconnected and reset all state');
    } catch (e) {
      debugPrint('❌ BLE: Error during disconnect: $e');
      // Force reset state even on error
      _connectedDeviceId = null;
      _isHost = false;
      _hostRoomCode = null;
      _messageChunks.clear();
      _writeRequestBuffer.clear();
      _notificationBuffer.clear();
    }
  }

  /// Stop all operations
  Future<void> stopAll() async {
    try {
      await disconnect();
      await stopAdvertising();
      await stopDiscovery();
      debugPrint('BLE: Stopped all operations');
    } catch (e) {
      debugPrint('BLE: Error stopping all: $e');
    }
  }

  /// Dispose resources
  void dispose() {
    _rescanTimer?.cancel();
    _rescanTimer = null;
    disconnect();
    _dataController.close();
    _devicesController.close();
    _connectionRequestController.close();
  }
}

/// Connection request model
class ConnectionRequest {
  final String deviceId;
  final String deviceName;
  final String authenticationToken;

  ConnectionRequest({
    required this.deviceId,
    required this.deviceName,
    required this.authenticationToken,
  });
}
