FROM node:24.11.1-bookworm-slim@sha256:48abc13a19400ca3985071e287bd405a1d99306770eb81d61202fb6b65cf0b57 AS console
WORKDIR /kit/typescript
COPY --from=agentkit typescript/ ./
RUN npm install --global pnpm@12.8.2 && pnpm install --frozen-lockfile --ignore-scripts
WORKDIR /kit/typescript/apps/ui
RUN pnpm build

FROM docker:29.1.3-cli@sha256:4fa0ee1f3a7e4354c4ea34558b6d4ee32859baf4973d4c8ccc8e7fe3dd730c04 AS dockercli

FROM python:3.12.14-slim-bookworm@sha256:1aaa65a85fda306ffb8b910824d4e93bdce61e212c7e87168123ea3073b41a1a
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
COPY requirements-web.txt /opt/requirements-web.txt
RUN pip install --no-cache-dir --require-hashes -r /opt/requirements-web.txt
COPY --from=artifacts wheels/ /opt/wheels/
RUN pip install --no-deps /opt/wheels/*.whl
COPY --from=runtime_support native_runtime_support/ /opt/app/native_runtime_support/
COPY --from=artifacts go-worker /opt/go-worker
COPY --from=console /kit/typescript/apps/ui/dist/ /opt/console/
COPY *.py /opt/app/
COPY tests/ /opt/app/tests/
WORKDIR /opt/app
CMD ["python", "console.py"]
