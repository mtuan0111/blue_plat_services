import re

with open('lib/src/data/datasources/ble_data_source.dart', 'r') as f:
    content = f.read()

# 1. Imports
content = content.replace("import 'package:ble_peripheral/ble_peripheral.dart';", "import 'package:universal_ble/universal_ble.dart';")

# 2. _peripheralSubscription
if '_peripheralSubscription' not in content:
    content = content.replace("StreamSubscription? _characteristicSubscription;", "StreamSubscription? _characteristicSubscription;\n  StreamSubscription? _peripheralSubscription;")

# 3. initialize -> check capabilities
# And stop/clearServices
content = content.replace("BlePeripheral.stopAdvertising();", "UniversalBlePeripheral.stopAdvertising();")
content = content.replace("BlePeripheral.clearServices();", "UniversalBlePeripheral.clearServices();")

init_old = """      // Initialize BLE Peripheral
      debugPrint('📡 BLE: Initializing BLE Peripheral...');
      await BlePeripheral.initialize();"""
init_new = """      // Initialize BLE Peripheral
      debugPrint('📡 BLE: Initializing BLE Peripheral...');
      final caps = await UniversalBlePeripheral.getCapabilities();
      if (!caps.supportsPeripheralMode) {
        throw Exception('Peripheral mode not supported on this device');
      }"""
content = content.replace(init_old, init_new)

# 4. addService
add_service_old = """      await BlePeripheral.addService(
        BleService(
          uuid: chatServiceUuid,
          primary: true,
          characteristics: [
            // Message characteristic (read, writeWithoutResponse, notify)
            BleCharacteristic(
              uuid: messageCharUuid,
              properties: [
                CharacteristicProperties.read.index,
                CharacteristicProperties.writeWithoutResponse.index,
                CharacteristicProperties.notify.index,
              ],
              value: null,
              permissions: [
                AttributePermissions.readable.index,
                AttributePermissions.writeable.index,
              ],
            ),
            // Room code characteristic (read only)
            BleCharacteristic(
              uuid: roomCodeCharUuid,
              properties: [CharacteristicProperties.read.index],
              value: utf8.encode(roomCode),
              permissions: [AttributePermissions.readable.index],
            ),
          ],
        ),
      );"""

add_service_new = """      await UniversalBlePeripheral.addService(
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
      );"""
content = content.replace(add_service_old, add_service_new)

# 5. Callbacks
callbacks_old = """      BlePeripheral.setWriteRequestCallback(_onWriteRequest);
      BlePeripheral.setCharacteristicSubscriptionChangeCallback(
        _onSubscriptionChange,
      );"""
callbacks_new = """      UniversalBlePeripheral.setWriteRequestHandlers(_onWriteRequest);
      _peripheralSubscription?.cancel();
      _peripheralSubscription = UniversalBlePeripheral.characteristicSubscriptionStream.listen(
        _onSubscriptionChange,
      );"""
content = content.replace(callbacks_old, callbacks_new)

# 6. startAdvertising
content = content.replace("await BlePeripheral.startAdvertising(", "await UniversalBlePeripheral.startAdvertising(")

# 7. stopAdvertising
if "_peripheralSubscription?.cancel();" not in content.split("Future<void> stopAdvertising()")[1]:
    content = content.replace("""      await UniversalBlePeripheral.clearServices();
      _hostRoomCode = null;""", """      await UniversalBlePeripheral.clearServices();
      _peripheralSubscription?.cancel();
      _hostRoomCode = null;""")

# 8. _onWriteRequest signature
write_req_old = """  WriteRequestResult? _onWriteRequest(
    String deviceId,
    String characteristicId,
    int offset,
    Uint8List? value,
  ) {"""
write_req_new = """  PeripheralWriteRequestResult _onWriteRequest(
    String deviceId,
    String characteristicId,
    int offset,
    Uint8List? value,
  ) {"""
content = content.replace(write_req_old, write_req_new)

content = content.replace("return null; // Success", "return PeripheralWriteRequestResult(); // Success")
content = content.replace("return WriteRequestResult(status: 1); // Error", "return PeripheralWriteRequestResult(); // Error")

# 9. _onSubscriptionChange signature
sub_change_old = """  void _onSubscriptionChange(
    String deviceId,
    String characteristicId,
    bool isSubscribed,
    String? name,
  ) {"""
sub_change_new = """  void _onSubscriptionChange(BlePeripheralCharacteristicSubscriptionChanged event) {
    String deviceId = event.deviceId;
    String characteristicId = event.characteristicId;
    bool isSubscribed = event.isSubscribed;
    String? name = event.name;"""
content = content.replace(sub_change_old, sub_change_new)

# 10. updateCharacteristic
update_old = """        await BlePeripheral.updateCharacteristic(
          characteristicId: messageCharUuid,
          value: Uint8List.fromList(chunk),
          deviceId: _connectedDeviceId,
        );"""
update_new = """        await UniversalBlePeripheral.updateCharacteristicValue(
          characteristicId: messageCharUuid,
          value: Uint8List.fromList(chunk),
          deviceId: _connectedDeviceId!,
        );"""
content = content.replace(update_old, update_new)

with open('lib/src/data/datasources/ble_data_source.dart', 'w') as f:
    f.write(content)
