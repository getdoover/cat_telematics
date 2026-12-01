# CAT VisionLink Processor

<img src="https://doover.com/wp-content/uploads/Doover-Logo-Landscape-Navy-padded-small.png" alt="Doover Logo" style="max-width: 300px;">

**A Doover cloud processor for CAT VisionLink telematics integration**

[![Version](https://img.shields.io/badge/version-0.1.0-blue.svg)](https://github.com/getdoover/cat_telematics)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

[Getting Started](#getting-started) | [Configuration](#configuration) | [API Reference](#api-reference) | [Development](DEVELOPMENT.md)

## Overview

This Doover cloud processor integrates with the CAT VisionLink telematics API to retrieve equipment data using the ISO 15143 standard. It runs serverless and is triggered on a configurable schedule to fetch and display real-time monitoring data for CAT heavy equipment:

- Engine status (running/stopped)
- Engine hours
- Odometer (km)
- GPS location
- Fuel level (%)
- Fuel consumption (24h and cumulative)

<br/>

## Getting Started

### Configuration

| Setting | Description | Required |
|---------|-------------|----------|
| **CAT API ID** | OAuth client ID for the CAT VisionLink API | Yes |
| **CAT API Secret** | OAuth client secret for the CAT VisionLink API | Yes |
| **Machine Make** | Equipment manufacturer (e.g. "CAT") | Yes |
| **Machine Model** | Equipment model (e.g. "D11T", "789C") | Yes |
| **Machine Serial** | Equipment serial number | Yes |
| **Schedule** | How often to fetch data from VisionLink | Yes |
| **Hide UI** | Hide this app's UI on the device page | No (default: off) |

<br/>

### Schedule Configuration

The processor uses a schedule trigger. Configure it with:
- Rate expressions: `rate(30 minutes)`, `rate(1 hour)`
- Cron expressions: `cron(0 */30 * * ? *)`
- Disabled: `disabled`

<br/>

## API Reference

### CAT VisionLink API Endpoints

| Endpoint | Description |
|----------|-------------|
| `https://fedlogin.cat.com/as/token.oauth2` | OAuth 2.0 token endpoint |
| `https://services.cat.com/telematics/iso15143/fleet/1` | Fleet overview |
| `https://services.cat.com/telematics/iso15143/fleet/equipment/makeModelSerial/{make}/{model}/{serial}` | Specific equipment data |

<br/>

### Data Structure

The API returns ISO 15143-compliant JSON with the following fields:

| Field | Description |
|-------|-------------|
| `Location` | Latitude and longitude coordinates |
| `EngineStatus` | Running state (boolean) |
| `CumulativeOperatingHours` | Total engine hours with timestamp |
| `Distance` | Odometer reading in kilometers |
| `FuelRemaining` | Current fuel level percentage |
| `FuelUsed` | Cumulative fuel consumption (litres) |
| `FuelUsedLast24` | Fuel used in last 24 hours (litres) |

<br/>

## UI Elements

| Element | Type | Description |
|---------|------|-------------|
| **Engine Running** | Boolean | Engine on/off status |
| **Engine Hours** | Numeric | Cumulative operating hours |
| **Odometer** | Numeric | Distance in kilometres |
| **Fuel Level** | Linear gauge | Fuel percentage with colour ranges |
| **Fuel Used (24h)** | Numeric | Fuel used in the last 24 hours (L) |
| **Cumulative Fuel** | Numeric | Total fuel used (L) |

The machine's GPS position is written to the device's `location` channel.

<br/>

## Need Help?

- Email: support@doover.com
- [Doover Documentation](https://docs.doover.com)

<br/>

## Version History

### v0.1.0 (Current)
- Initial release
- OAuth 2.0 authentication with CAT VisionLink
- Scheduled equipment telemetry retrieval
- UI with fuel gauge and status indicators

<br/>

## License

This processor is licensed under the [Apache License 2.0](LICENSE).
