ruff check . && \
pyright && \
bandit -r src/ -ll && \
semgrep --config p/python --config p/fastapi --error src/ && \
pip-audit && \
pytest