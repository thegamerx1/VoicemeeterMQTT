# MQTT topics

`{base}` is the topic prefix, `{BaseTopic}/{InstanceId}` by default (see [configuration](configuration.md)).

## Voicemeeter

```text
{base}/strip{n}/gain
{base}/strip{n}/gain/set
{base}/strip{n}/muted
{base}/strip{n}/muted/set
{base}/bus{n}/gain
{base}/bus{n}/gain/set
{base}/bus{n}/muted
{base}/bus{n}/muted/set
```

The number of strips and buses is detected from the installed Voicemeeter edition.

### Restarting the audio engine

```text
{base}/voicemeeter/restart/set
```

Publish exactly `RESTART`, non-retained, QoS 1. In Home Assistant this is a configuration button on the Voicemeeter device.

- Both the service and Voicemeeter need to be available.
- It restarts the audio engine, not the Voicemeeter app or this service. Audio drops out briefly.
- Requests are ignored while a restart is pending or within 10 seconds of the last accepted one.
- After a restart the service waits a 1 second grace period, then up to 30 seconds for Voicemeeter to come back before it publishes fresh state.

## Availability

```text
{base}/status
{base}/voicemeeter/status
{base}/audio/status
```

## Windows audio endpoints

```text
{base}/audio/{playback|capture}/{stableEndpointHash}/volume
{base}/audio/{playback|capture}/{stableEndpointHash}/muted
{base}/audio/{playback|capture}/{stableEndpointHash}/peak
{base}/audio/{playback|capture}/{stableEndpointHash}/default
```

## Home Assistant discovery

Retained device discovery:

```text
{DiscoveryPrefix}/device/voicemeeter-{InstanceId}/config
{DiscoveryPrefix}/device/windows-audio-{InstanceId}/config
```

All active playback and capture endpoints appear as entities on one Windows Audio device. Entity names include the endpoint name and Playback/Capture.

## Retain and QoS

| Message | Retained | QoS |
| --- | --- | --- |
| Service Last Will (`offline`) | yes | 1 |
| Discovery | yes | 1 |
| Gain, mute and audio state | yes | 1 |
| Peak level | no | 0 |
| Commands | must be no (retained commands are rejected) | |

After every reconnect the service resubscribes, updates discovery, republishes current state and then marks itself online.

When `homeassistant/status` becomes `online`, current state is republished after a short random delay. Discovery isn't sent again.
