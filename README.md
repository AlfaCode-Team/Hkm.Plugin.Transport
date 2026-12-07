# Hkm.Plugin.Transport

Accepts TCP connections and exposes each as a duplex pair of pipes. Knows no protocol.

A plugin for the [AlfacodeTeam Service Platform](https://github.com/AlfaCode-Team/AlfacodeTeam.ServicePlatform) — the Gated Demand Architecture kernel for .NET. Pure C#, Base Class Library only, no third-party dependencies.

```
dotnet add package Hkm.Plugin.Transport
```

## What it declares

`module.json` is the single source of truth the kernel reads at boot. This section is generated from it.

| | |
|---|---|
| **Solves** | `net.transport` |
| **Requires** | *nothing* |
| **Exposes** | `ITransportServer`, `TransportOptions` |

### Configuration

Every one of these is declared in `module.json`. A key the module reads but does not declare fails the boot rather than reading as absent.

| Key | Type | Default |
|---|---|---|
| `TRANSPORT_HOST` | string | `"127.0.0.1"` |
| `TRANSPORT_PORT` | int | `8080` |
| `TRANSPORT_BACKLOG` | int | `512` |
| `TRANSPORT_MAX_CONNECTIONS` | int | `0` |
| `TRANSPORT_INPUT_HIGH_WATER` | int | `65536` |
| `TRANSPORT_OUTPUT_HIGH_WATER` | int | `65536` |
| `TRANSPORT_READ_SEGMENT` | int | `4096` |
| `TRANSPORT_NO_DELAY` | bool | `true` |
| `TRANSPORT_IDLE_TIMEOUT_SECONDS` | int | `120` |
| `TRANSPORT_SHUTDOWN_TIMEOUT_SECONDS` | int | `10` |

## Package dependencies

Pinned to an **exact** version, deliberately:

- [`AlfacodeTeam.ServicePlatform.Kernel`](https://github.com/AlfaCode-Team/AlfacodeTeam.ServicePlatform)

The whole platform ships on one version number. A plugin references the kernel and sometimes a sibling, and .NET resolves those references at **build** time but binds them at **load** time: a signature that changed between two independently-versioned packages is not a compile error in the consuming application, it is a `MissingMethodException` the first time that code path runs. So every first-party reference here is written `[0.1.0]` — in brackets, meaning that version and no other — and the combination you restore is the combination that was built and tested together.

## Composing it

How the twelve plugins order themselves, what each security decision costs, and how to run them as a service are documented once for the whole set, in [the kernel repository](https://github.com/AlfaCode-Team/AlfacodeTeam.ServicePlatform/blob/main/plugins/README.md).

## Licence

MIT. See [LICENSE](LICENSE).
