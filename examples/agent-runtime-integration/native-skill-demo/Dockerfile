FROM python:3.12.14-slim-bookworm@sha256:1aaa65a85fda306ffb8b910824d4e93bdce61e212c7e87168123ea3073b41a1a

ENV PYTHONDONTWRITEBYTECODE=1
RUN python -m venv /opt/native-demo/venv
COPY requirements-native.txt /opt/native-demo/requirements-native.txt
RUN /opt/native-demo/venv/bin/pip install --no-cache-dir --require-hashes -r /opt/native-demo/requirements-native.txt
COPY --from=runtime_support native_runtime_support/ /opt/native-demo/bin/native_runtime_support/
COPY guest/ /opt/native-demo/bin/
COPY plugin/ /opt/native-demo/plugin/
COPY model.py /opt/native-demo/model.py
RUN /opt/native-demo/venv/bin/python -c 'import claude_agent_sdk,pathlib; pathlib.Path("/opt/native-demo/bin/claude").symlink_to(pathlib.Path(claude_agent_sdk.__file__).parent / "_bundled/claude")'
RUN /opt/native-demo/venv/bin/python /opt/native-demo/bin/admit.py build
ENTRYPOINT ["/opt/native-demo/venv/bin/python", "/opt/native-demo/bin/guard.py"]
