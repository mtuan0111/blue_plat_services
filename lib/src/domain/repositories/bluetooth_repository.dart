import '../entities/bluetooth_device_info.dart';

abstract class BluetoothRepository {
  Stream<List<BluetoothDeviceInfo>> get devicesStream;
  Stream<Map<String, dynamic>> get connectionRequestStream;
  Stream<Map<String, dynamic>> get incomingDataStream;

  Future<void> startAdvertising(String roomCode, String userName);
  Future<void> stopAdvertising();
  Future<void> startDiscovery(String userName);
  Future<void> stopDiscovery();
  Future<void> requestConnection(String endpointId, String userName);
  Future<void> acceptConnection(String endpointId);
  Future<void> rejectConnection(String endpointId);
  Future<void> disconnect();
  Future<void> sendData(Map<String, dynamic> data);
  Future<bool> requestPermissions();

  /// Whether the last [requestPermissions] was refused in a way the system
  /// won't ask about again, so only its settings can change it.
  bool get permissionsPermanentlyDenied;

  /// Opens this app's page in the system settings.
  Future<bool> openPermissionSettings();
  Future<String> getDeviceName();
  String? get hostRoomCode;
}
