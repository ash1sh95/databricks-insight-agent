# Databricks Insight Agent

## Stagefit | How many Spark workers should I try?

[Open the estimator](https://ash1sh95.github.io/stagefit/) · [Download Chrome extension](https://ash1sh95.github.io/stagefit/Stagefit.zip) · [Source and assumptions](stagefit/README.md)

Replay task timings on your machine before spending money on a cluster experiment. Compare 12 worker counts, inspect the tradeoff between time and worker cost, and export a CSV. No Databricks login or model calls. The estimate is a starting point for a trial, not a production sizing guarantee.

[![Stagefit running on synthetic Spark tasks](docs/stagefit.png)](https://ash1sh95.github.io/stagefit/)

## Workspace agent prototype

[![Python](https://img.shields.io/badge/python-3.8+-blue.svg)](https://www.python.org/downloads/)
[![Databricks](https://img.shields.io/badge/Databricks-14.0+-red.svg)](https://databricks.com/)
[![DSPy](https://img.shields.io/badge/DSPy-2.4+-green.svg)](https://dspy.ai/)
[![MLflow](https://img.shields.io/badge/MLflow-2.10+-orange.svg)](https://mlflow.org/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

The separate Python prototype below explores monitoring and analysis of Databricks system tables. The Stagefit test results cover the local sizing tool only, not the workspace prototype.

## 🚀 Features

- **Multi-Agent Architecture**: Intelligent agents for data ingestion, network analysis, cybersecurity monitoring, orchestration, and reporting
- **DSPy Integration**: Advanced prompt optimization for LLM-based analysis
- **MLflow Tracking**: Comprehensive experiment tracking and model versioning
- **Real-time Monitoring**: Continuous analysis of Databricks system tables
- **Auditability**: Demonstration patterns for logging and access controls; no compliance certification is claimed.
- **Scalable Deployment**: Optimized for Databricks Jobs and Workflows
- **Evaluation Framework**: Built-in scoring and performance metrics

## 🏗️ Architecture

```mermaid
graph TD
    A[Data Ingestion Agent] --> B[Orchestrator Agent]
    B --> C[Network Analysis Agent]
    B --> D[Cyber Security Agent]
    C --> E[Reporting Agent]
    D --> E
    E --> F[Enterprise Dashboard]
    B --> G[MLflow Tracking]
    C --> H[DSPy Framework]
    D --> H
```

## 📋 Prerequisites

- Databricks Workspace with system table access
- Python 3.8+
- Databricks CLI configured
- OpenAI API key (for DSPy)

## 🛠️ Installation

1. Clone the repository:
```bash
git clone https://github.com/yourusername/databricks-insight-agent.git
cd databricks-insight-agent
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

3. Configure environment variables:
```bash
cp .env.example .env
# Edit .env with your Databricks and OpenAI credentials
```

## 🚀 Quick Start

1. Set up Databricks connection:
```python
from src.agents.data_ingestion import DataIngestionAgent

agent = DataIngestionAgent()
agent.connect_databricks()
```

2. Run the orchestrator:
```python
from src.agents.orchestrator import OrchestratorAgent

orchestrator = OrchestratorAgent()
orchestrator.run_analysis()
```

## 📊 Use Cases

- **Network Monitoring**: Detect connectivity issues, bandwidth anomalies, and traffic patterns
- **Security Analysis**: Identify unauthorized access, data exfiltration attempts, and compliance violations
- **Operational Insights**: Monitor cluster performance, job failures, and resource utilization
- **Automated Reporting**: Generate executive summaries and alert notifications

## 🔧 Configuration

See [config/](config/) for detailed configuration options including:
- Agent parameters
- DSPy optimization settings
- MLflow experiment configurations
- Databricks connection settings

## 📈 Evaluation & Scoring

The system includes comprehensive evaluation metrics:
- Agent accuracy and response time
- Insight quality scoring
- False positive/negative rates
- Performance benchmarks

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- Built with [DSPy](https://dspy.ai/) for prompt optimization
- Powered by [Databricks](https://databricks.com/) platform
- Experiment tracking with [MLflow](https://mlflow.org/)

## 📞 Support

For questions and support, please open an issue on GitHub or contact the maintainers.

---

**Note**: This is a demonstration repository showcasing advanced AI engineering practices for Databricks environments. Ensure proper security measures are in place before deploying in production.
