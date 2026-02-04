# CAT VisionLink Processor

<img src="https://doover.com/wp-content/uploads/Doover-Logo-Landscape-Navy-padded-small.png" alt="Doover Logo" style="max-width: 300px;">

**A Doover cloud processor for CAT VisionLink telematics integration**

[![Version](https://img.shields.io/badge/version-0.1.0-blue.svg)](https://github.com/getdoover/cat_visionlink)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

[Getting Started](#getting-started) | [Configuration](#configuration) | [API Reference](#api-reference) | [Development](#development)

## Overview

This Doover cloud processor integrates with the CAT VisionLink telematics API to retrieve equipment data using the ISO 15143 standard. It runs serverless and is triggered on a configurable schedule to fetch and display real-time monitoring data for CAT heavy equipment:

- Engine status (running/stopped)
- Engine hours
- Odometer (km)
- GPS location
- Fuel level (%)
- Fuel consumption (24h and cumulative)

## Getting Started

### Installation

This processor can be installed onto devices through the Doover platform or managed via the Doover CLI.

```bash
doover app publish --profile dv2
```

### Configuration

| Setting | Description | Required |
|---------|-------------|----------|
| **Fetch Schedule** | Schedule for data fetching (e.g., `rate(30 minutes)`) | No (default: 30 min) |
| **CAT API Client ID** | OAuth client ID for CAT VisionLink API | Yes |
| **CAT API Client Secret** | OAuth client secret for CAT VisionLink API | Yes |
| **Machine Make** | Equipment manufacturer (e.g., "CAT") | Yes |
| **Machine Model** | Equipment model (e.g., "D11T", "789C") | Yes |
| **Machine Serial Number** | Equipment serial number | Yes |

### Schedule Configuration

The processor uses a schedule trigger. Configure it with:
- Rate expressions: `rate(30 minutes)`, `rate(1 hour)`
- Cron expressions: `cron(0 */30 * * ? *)`
- Disabled: `disabled`

## API Reference

### CAT VisionLink API Endpoints

| Endpoint | Description |
|----------|-------------|
| `https://fedlogin.cat.com/as/token.oauth2` | OAuth 2.0 token endpoint |
| `https://services.cat.com/telematics/iso15143/fleet/1` | Fleet overview |
| `https://services.cat.com/telematics/iso15143/fleet/equipment/makeModelSerial/{make}/{model}/{serial}` | Specific equipment data |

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

## UI Elements

| Element | Type | Description |
|---------|------|-------------|
| **Status Icon** | StatusIcon | Visual indicator of engine state |
| **Engine Running** | Boolean | Engine on/off status |
| **Engine Hours** | Numeric | Cumulative operating hours |
| **Odometer** | Numeric | Distance in kilometers |
| **Fuel Level** | Gauge | Fuel percentage with color ranges |
| **Location** | Location | GPS coordinates (hidden) |

## Development

### Prerequisites

- Python 3.13+
- uv package manager

### Setup

```bash
# Install dependencies
uv sync

# Run tests
uv run pytest tests/

# Build deployment package
./build.sh
```

### Project Structure

```
cat_visionlink/
├── src/cat_visionlink/
│   ├── __init__.py        # Lambda handler entry point
│   ├── application.py     # Main processor logic
│   ├── app_config.py      # Configuration schema
│   ├── app_ui.py          # UI components
│   └── cat_api.py         # CAT VisionLink API client
├── tests/
│   └── test_imports.py    # Import tests
├── build.sh               # Build script for deployment
├── doover_config.json     # Processor metadata
└── pyproject.toml         # Python dependencies
```

### Building for Deployment

Run the build script to create the deployment package:

```bash
./build.sh
```

This creates `package.zip` which can be published with:

```bash
doover app publish --profile dv2
```

## Need Help?

- Email: support@doover.com
- [Doover Documentation](https://docs.doover.com)

## Version History

### v0.1.0 (Current)
- Initial release
- OAuth 2.0 authentication with CAT VisionLink
- Scheduled equipment telemetry retrieval
- UI with fuel gauge and status indicators

## License

This processor is licensed under the [Apache License 2.0](LICENSE).
