# Contributing

This project welcomes contributions and suggestions. Most contributions require you to agree to a Contributor License Agreement (CLA) declaring that you have the right to, and actually do, grant us the rights to use your contribution.

## How to contribute

1. **Fork** the repository
2. **Create a feature branch** from `main`
3. **Make your changes** — follow the existing code style and patterns
4. **Test your changes** by deploying to a Fabric Lakehouse and running all 4 notebooks in order
5. **Submit a pull request** with a clear description of what changed and why

## What makes a good contribution

- New industry-specific rule sets (e.g., healthcare, retail, financial services)
- Additional rule expression patterns and examples
- Improvements to the Purview integration playbook
- Performance optimizations for the rules engine
- Documentation improvements

## Guidelines

- Keep the engine generic — business logic belongs in the rules config table, not in the engine code
- Test with at least 10 rules and 15+ records to cover edge cases
- Update the README if you add new capabilities
- Follow PEP 8 for Python code style

## Reporting issues

Use the GitHub issue tracker to report bugs or suggest features. Include:
- What you expected to happen
- What actually happened
- Steps to reproduce
- Fabric runtime version and Spark version

## Code of Conduct

This project has adopted the [Microsoft Open Source Code of Conduct](https://opensource.microsoft.com/codeofconduct/). For more information see the [Code of Conduct FAQ](https://opensource.microsoft.com/codeofconduct/faq/) or contact [opencode@microsoft.com](mailto:opencode@microsoft.com) with any additional questions or comments.
