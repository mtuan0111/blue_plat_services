# BLE Platform Services

Cross-platform Bluetooth Low Energy (BLE) services for Flutter applications.

## Features

- **Cross-platform BLE support**: Works on both iOS and Android
- **P2P Communication**: Direct device-to-device communication
- **Room-based connections**: Host and join rooms using room codes
- **Real-time messaging**: Stream-based message exchange
- **Permission handling**: Built-in permission management
- **🆕 App-specific prefixes**: Prevent conflicts between different applications

## Installation

Add this to your package's `pubspec.yaml` file:

```yaml
dependencies:
  ble_plat_services:
    path: ../ble_plat_services
```

## Usage

### Basic Setup with App Prefix

**Important**: Always initialize `BleDataSource` with a unique `appPrefix` to prevent conflicts with other apps using this package.

```dart
import 'package:ble_plat_services/ble_plat_services.dart';

// Initialize with your app-specific prefix
final bleDataSource = BleDataSource(appPrefix: 'myapp');
final repository = BluetoothRepositoryImpl(dataSource: bleDataSource);

// Start advertising as host
await repository.startAdvertising(roomCode: 'ABC123', userName: 'Player1');
// Device advertises as: "myapp-ABC123"

// Or discover and join as client
await repository.startDiscovery(userName: 'Player2');
// Only discovers devices with "myapp-" prefix

// Listen for messages
repository.incomingDataStream.listen((data) {
  print('Received: $data');
});

// Send messages
await repository.sendData({'type': 'message', 'content': 'Hello!'});
```

### App Prefix Guidelines

- **Use lowercase**: `'myapp'`, `'chatapp'`, `'nucatch'`
- **Keep it short**: 3-10 characters recommended
- **Make it unique**: Identifies your specific application
- **Avoid special characters**: Use only letters and numbers
- **No spaces**: Use hyphens or underscores if needed

### Why App Prefix?

The app prefix ensures that devices only discover and connect with compatible applications:

- **nucatch** (prefix: `'nucatch'`) → devices advertise as `nucatch-1234`
- **chat_bluetooth** (prefix: `'chatapp'`) → devices advertise as `chatapp-5678`

This prevents accidental connections between different apps using the same BLE package.

## Example: Complete Integration

```dart
// Initialize BLE infrastructure
final bleDataSource = BleDataSource(appPrefix: 'myapp');
final bluetoothRepository = BluetoothRepositoryImpl(
  dataSource: bleDataSource,
);
final bleService = ChatBleService(repository: bluetoothRepository);

// Request permissions
await bleService.requestPermissions();

// Host: Create a room
final roomCode = await bleService.createRoom('HostUser');
print('Room created: $roomCode'); // Device advertises as "myapp-<roomCode>"

// Guest: Start scanning
await bleService.startScanning('GuestUser');
// Only discovers devices with "myapp-" prefix

// Connect to discovered device
await bleService.connectToDevice(
  endpointId: deviceId,
  roomCode: roomCode,
  userName: 'GuestUser',
);

// Send and receive messages
bleService.incomingDataStream.listen((data) {
  print('Received: $data');
});

await bleService.sendMessage('Hello!', DateTime.now());
```

## Components

- **BleDataSource**: Core BLE communication layer with app prefix support
- **BluetoothRepository**: Abstract repository interface
- **BluetoothRepositoryImpl**: Repository implementation
- **BluetoothDeviceInfo**: Device information entity
- **BluetoothConstants**: Shared constants

## Platform Support

- ✅ iOS 13+
- ✅ Android 5.0+ (API 21+)
- ✅ Android 12+ (with new Bluetooth permissions)

## License

MIT
