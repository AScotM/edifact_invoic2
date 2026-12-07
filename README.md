# EDIFACT INVOIC Engine 3.0

**Enterprise Electronic Invoice Generation, Serialization and Validation Engine**

Python 3.11+ | UN/EDIFACT D96A | Linux | GPL-3.0-or-later | Zero dependencies

## Overview

EDIFACT INVOIC Engine is a standalone Python application for generating, inspecting and structurally validating electronic invoice messages targeting the UN/EDIFACT INVOIC D96A directory. Developed as part of Cybernetic Garden, it focuses on enterprise interoperability, numerical precision and dependency-free deployment.

## Features

- JSON and Python dictionary invoice input
- Decimal-based financial arithmetic and VAT aggregation
- Independent quantity and price precision
- Configurable EDIFACT service characters and release-character-aware tokenization
- Character encoding validation during generation
- Automatic message and interchange references
- Envelope reference and segment count verification
- Atomic file replacement and file synchronization
- SHA-256 integrity reporting and JSON diagnostics
- CLI input size restrictions and built-in regression checks
- Moon-inspired ANSI terminal styling
- Standard-library-only implementation

## Architecture

```text
JSON / Python dictionary
        |
Input sanitization and validation
        |
Financial arithmetic and segment serialization
        |
Envelope validation and character encoding
        |
Atomic file write and SHA-256 diagnostics
```

The core classes are `EDIFACTConfig`, `EDIFACTValidator`, `EDIFACTGenerator` and `Composite`. Structured exceptions distinguish validation and generation failures.

## Requirements and installation

Python 3.11 or newer and a writable output directory. No third-party packages are required. Suitable for Oracle Linux, RHEL, Rocky Linux, AlmaLinux, CentOS Stream, Fedora and other compatible systems.

```bash
sudo dnf install python3
python3 --version
python3 main.py --help
```

## Quick start

```bash
python3 main.py demo -o demo.edi
cat demo.edi
python3 main.py validate demo.edi
python3 main.py inspect demo.edi
```

## Command-line interface

| Command | Purpose |
|---|---|
| `generate INPUT` | Generate an EDI invoice from JSON |
| `demo` | Generate a demonstration invoice |
| `validate INPUT` | Validate interchange structure |
| `inspect INPUT` | Display message metadata |
| `self-test` | Execute built-in regression checks |
| `--json` | Global machine-readable diagnostics option |
| `-o`, `--output` | Output filename for generation or demo |

## Generating an invoice

Create `invoice.json`:

```json
{
  "invoice_number": "INV-2026-001",
  "invoice_date": "20261207",
  "due_date": "20270106",
  "currency": "EUR",
  "charset": "UNOC",
  "version": "3",
  "sender_id": "COMPANY_A",
  "receiver_id": "COMPANY_B",
  "test_indicator": "1",
  "tax_rate": "21.00",
  "parties": {
    "buyer": {"id": "BUYER001", "name": "Example Buyer"},
    "seller": {"id": "SELLER001", "name": "Example Seller"}
  },
  "items": [
    {
      "id": "1234567890123",
      "description": "Enterprise Linux Service",
      "quantity": "10",
      "price": "25.50",
      "unit": "PCE",
      "tax_rate": "21.00"
    }
  ]
}
```

```bash
python3 main.py generate invoice.json -o invoice.edi
python3 main.py validate invoice.edi
```

Omit `-o` to use the automatically derived filename.

## EDIFACT message structure

| Segment | Purpose |
|---|---|
| UNA | Service string advice |
| UNB / UNZ | Interchange envelope |
| UNH / UNT | Message envelope |
| BGM | Beginning of message |
| DTM | Date and time information |
| PAI | Payment instructions |
| NAD | Name and address |
| LOC | Location identification |
| COM | Communication contact |
| CUX | Currency information |
| LIN | Line item identification |
| IMD | Item description |
| QTY | Quantity |
| PRI | Price information |
| TAX | Tax information |
| FTX | Free text |
| FII | Financial institution information |
| UNS | Section control |
| MOA | Monetary amount |

## Financial arithmetic

The engine uses `decimal.Decimal` and `ROUND_HALF_UP` instead of binary floating-point arithmetic for financial calculations. The default monetary precision is two decimal places. Quantities and unit prices retain up to six decimal places. Represent decimal values as JSON strings to preserve precision.

```text
Quantity:       1.234000
Unit price:     2.345000
Net amount:     2.89 EUR
VAT rate:       21%
VAT amount:     0.61 EUR
Invoice total:  3.50 EUR
```

## Character encoding

UNOA uses a restricted ASCII repertoire, UNOB uses ASCII encoding, and UNOC uses ISO-8859-1. UNOC is the default. These checks do not constitute complete repertoire validation for every syntax version. The inspection CLI decodes input using ISO-8859-1.

## Diagnostics and integrity

```bash
python3 main.py --json generate invoice.json -o invoice.edi
python3 main.py --json inspect invoice.edi
sha256sum invoice.edi
```

Diagnostics include message and interchange references, directory, segment count (excluding UNA), line item count, segment type distribution and SHA-256 digest. Generation also reports the output path. Operational logging is written separately to standard error.

Output uses a temporary file, file synchronization and atomic replacement. SHA-256 supports integrity verification against a trusted digest; it does not authenticate the sender. Existing output files may be replaced.

## Validation and testing

The structural validator checks service character uniqueness, segment termination, envelope ordering, required envelope segments, message and interchange references, declared counts, presence of UNS and incomplete release sequences.

```bash
python3 main.py self-test
python3 main.py --json self-test
```

The five built-in checks cover generation and inspection, fractional precision, financial totals, reserved character escaping and missing UNS detection.

## Terminal interface

ANSI styling is automatically enabled for terminal output. Disable it with:

```bash
NO_COLOR=1 python3 main.py inspect invoice.edi
```

## Automation

Exit codes: `0` success, `1` handled operational failure, `2` invalid command-line arguments.

```bash
python3 main.py generate invoice.json -o invoice.edi &&
    python3 main.py validate invoice.edi
```

The CLI limits input files to 10 MiB. Use appropriate filesystem permissions, access controls and retention policies for sensitive commercial information.

## Current limitations

- Single-message interchanges and commercial invoices only
- Limited supported currency list
- Structural validation rather than complete directory-level grammar validation
- No trading-partner-specific implementation guides or certified EANCOM support
- No digital signatures or AS2, SFTP or VAN transport integration
- No independent standards conformance certification

Generated invoices must be checked against the receiving organization's implementation requirements before production deployment.

## Roadmap

Complete directory-aware grammar validation, additional INVOIC directories, credit and debit notes, expanded VAT categories, multi-message interchanges, EDIFACT-to-JSON conversion, trading partner profiles, batch processing and external conformance testing.

## Project structure

```text
edifact_invoic2/
├── main.py
├── README.md
└── LICENSE
```

## License

GNU General Public License v3.0 or later.

SPDX-License-Identifier: GPL-3.0-or-later

https://www.gnu.org/licenses/gpl-3.0.html

## Cybernetic Garden

An independent engineering environment dedicated to Linux infrastructure, systems programming, enterprise integration, protocol engineering and computational reliability.

**Precision. Integrity. Interoperability.**
