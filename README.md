# Voicemeeter MQTT

Control Voicemeeter and your Windows audio devices from Home Assistant over MQTT.

![Home Assistant dashboard with Voicemeeter input and output gain sliders, mute buttons and a Restart audio engine button](docs/images/dashboard.png)

<details>
<summary>Voicemeeter device page in Home Assistant</summary>

![Home Assistant device page for Voicemeeter Potato with gain sliders and mute switches for each strip and bus](docs/images/device-page.png)

</details>

## Features

- Change gain and mute any Voicemeeter strip or bus from Home Assistant
- See volume, mute, peak level and the default device for every Windows playback and recording device
- Restart the Voicemeeter audio engine with a button in Home Assistant
- Devices show up in Home Assistant on their own through MQTT discovery
- Works without Voicemeeter too, for Windows audio only
- Run it on several PCs with the same broker; each one gets its own devices

## Getting started

Needs Windows, the [.NET 10 x64 Runtime](https://dotnet.microsoft.com/download/dotnet/10.0) and an MQTT broker. Voicemeeter is optional.

1. Download `Voicemeeter.exe` from the [latest release](https://github.com/thegamerx1/VoicemeeterMQTT/releases/latest).
2. Run it once. It creates `%LOCALAPPDATA%\voicemeetermqtt\config.json`.
3. Set `BrokerHost`, `BrokerPort`, `Username` and `Password` in that file, then start it again.

A **Voicemeeter** device and a **Windows Audio** device appear in Home Assistant under MQTT.

## Known issues / Todo

- Voicemeeter input and output levels aren't published yet, only gain and mute

## Why

I sometimes listen to music and want to mute or lower the volume from my phone. This allows me to do that from the Home Assistant APP.

## More docs

[Configuration](docs/configuration.md) · [MQTT topics](docs/mqtt.md) · [Development](docs/development.md) · [Voicemeeter Remote API (PDF)](https://download.vb-audio.com/Download_CABLE/VoicemeeterRemoteAPI.pdf)

## License

MIT
