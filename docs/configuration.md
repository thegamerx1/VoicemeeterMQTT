# Configuration

The config file lives at:

```text
%LOCALAPPDATA%\voicemeetermqtt\config.json
```

It's created with defaults on first run. Edit it and restart the service.

## Example

```json
{
  "BrokerHost": "localhost",
  "BrokerPort": 1883,
  "ClientId": "voicemeeter-service",
  "InstanceId": "studio-pc-a1b2c3d4",
  "BaseTopic": "voicemeeter",
  "UseInstanceInBaseTopic": true,
  "DiscoveryPrefix": "homeassistant",
  "HomeAssistantStatusTopic": "homeassistant/status",
  "UpdateIntervalMs": 1000,
  "AudioUpdateIntervalMs": 1000,
  "KeepAliveSeconds": 60,
  "ReconnectMinSeconds": 1,
  "ReconnectMaxSeconds": 60,
  "Username": "",
  "Password": "",
  "UseEncryption": false,
  "SkipCertificateValidation": false
}
```

## Notes

- `InstanceId` is generated once and saved. It keeps topics, client IDs and Home Assistant entities separate when several PCs use the same broker.
- The MQTT client ID is built from `ClientId` + `InstanceId`. If it's too long, it's shortened to at most 23 alphanumeric characters so it works with strict MQTT 3.1.1 brokers.
- With `UseInstanceInBaseTopic=true`, the topic prefix is `{BaseTopic}/{InstanceId}`, for example `voicemeeter/studio-pc-a1b2c3d4`.
- `UseEncryption` turns TLS on or off. The port doesn't affect it: using 8883 doesn't enable TLS on its own.
- `SkipCertificateValidation=true` is insecure. Only use it for testing.
