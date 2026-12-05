# Development

Needs the .NET 10 SDK on Windows.

```bash
dotnet build ./Voicemeeter/Voicemeeter.csproj -c Release
dotnet run --project ./Voicemeeter.Tests/Voicemeeter.Tests.csproj -c Release
dotnet run --project ./Voicemeeter/Voicemeeter.csproj -c Release
```

Publish the Windows x64 release (same command the release workflow uses):

```bash
dotnet publish ./Voicemeeter/Voicemeeter.csproj -c Release -r win-x64 --no-self-contained -p:PublishSelfContained=false -p:PublishSingleFile=true -p:PublishTrimmed=false -p:PublishReadyToRun=false -p:DebugType=None -p:DebugSymbols=false -o ./artifacts/win-x64
```

The output is a single framework-dependent `Voicemeeter.exe`. It needs the regular .NET 10 x64 Runtime, not the Desktop Runtime. The project targets `net10.0-windows` and uses `NAudio.Wasapi` for Windows audio.

Trimming stays off because the app uses COM and loads native exports at runtime.

## Voicemeeter API reference

VB-Audio's [Voicemeeter Remote API (PDF)](https://download.vb-audio.com/Download_CABLE/VoicemeeterRemoteAPI.pdf).