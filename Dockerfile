FROM node:26-alpine AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web ./
RUN npm run build

FROM python:3.15-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
# The dependencies first, against empty packages, so that editing code does not reinstall them.
COPY pyproject.toml ./
RUN mkdir cadence pipelines \
    && touch README.md cadence/__init__.py pipelines/__init__.py \
    && pip install --no-cache-dir -e ".[llm]"
COPY . .
COPY --from=web /web/dist web/dist
RUN useradd --system cadence && install -d -o cadence /data
USER cadence
CMD ["cadence", "worker"]
