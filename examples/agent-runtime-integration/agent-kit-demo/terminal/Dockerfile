FROM python:3.12.14-slim-bookworm@sha256:1aaa65a85fda306ffb8b910824d4e93bdce61e212c7e87168123ea3073b41a1a
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 TERM=xterm-256color
COPY --from=terminal_support requirements.txt /opt/requirements-terminal.txt
COPY terminal/requirements.txt /opt/requirements-api.txt
RUN pip install --no-cache-dir --require-hashes -r /opt/requirements-terminal.txt -r /opt/requirements-api.txt
COPY --from=terminal_support *.py /opt/app/claude_terminal/
COPY terminal/api.py /opt/app/terminal_api.py
COPY native_records.py native_archive.py /opt/app/
RUN mkdir -p /archive /receipts
WORKDIR /opt/app
ENTRYPOINT ["python", "-m", "terminal_api"]
