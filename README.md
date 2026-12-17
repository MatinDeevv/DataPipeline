<p align="center">
  ![Public](https://img.shields.io/badge/Public-1A7A3E?style=for-the-badge) ![Size](https://img.shields.io/badge/Size-563KB-4A90E2?style=for-the-badge) ![Batchfile](https://img.shields.io/badge/Batchfile-00539C?style=for-the-badge&logo=windows&logoColor=white) ![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
</p>

<h1 align="center">
  DataPipeline — MT5 Dataset Pipeline
</h1>

<p align="center">
  The only substantive, architecturally serious repo: tested truth-gated MT5 dataset pipeline with provenance and acceptance rules.
</p>

<p align="center">
![mt5](https://img.shields.io/badge/mt5-2E86AB?style=flat-square) ![dataset-pipeline](https://img.shields.io/badge/dataset-pipeline-2E86AB?style=flat-square) ![truth-gate](https://img.shields.io/badge/truth-gate-2E86AB?style=flat-square) ![provenance](https://img.shields.io/badge/provenance-2E86AB?style=flat-square) ![quantitative-finance](https://img.shields.io/badge/quantitative-finance-2E86AB?style=flat-square) ![pytest](https://img.shields.io/badge/pytest-2E86AB?style=flat-square) ![27-tests](https://img.shields.io/badge/27-tests-2E86AB?style=flat-square) ![windows](https://img.shields.io/badge/windows-2E86AB?style=flat-square)
</p>

---

## 📖 Overview

A research-grade MT5 dataset pipeline with a real truth gate. Features catalog/compiler/truth/features/labels/state/storage modules, pydantic/polars typing, explicit acceptance thresholds (total>=80, coverage>=85, leakage==100, feature>=80, label>=80, source>=60, lineage==100), and 27 test files with real assertions. Windows+MT5 bound.

---

## 🚀 Quick Start

### Installation

```bash
pip install -e .
```

### Run

```bash
pytest tests/ -v
```

---

## 🛠️ Architecture

```
DataPipeline/
├── README.md          # This file
├── src/               # Core source code
├── tests/             # Test suite
├── docs/              # Documentation
└── config/            # Configuration files
```

---

## 📊 Project Health

| Metric | Status |
|--------|--------|
| Visibility | Public |
| Size | 563 KB |
| Last Activity | 2026-04-05T21:34:03Z |
| Languages | Batchfile, Python |

---

## 🗺️ Roadmap

- [ ] Add comprehensive test coverage
- [ ] Configure CI/CD pipeline
- [ ] Add documentation and examples
- [ ] Harden security and secrets management
- [ ] Prepare for production release

---

## 📜 License

All Rights Reserved. Internal use only.

---

<p align="center">
  Built with ⚡ for the MatinDeevv portfolio
</p>
