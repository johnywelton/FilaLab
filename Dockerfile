FROM cgr.dev/chainguard/python:latest-dev as buildando
WORKDIR /app
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt

FROM cgr.dev/chainguard/python:latest

WORKDIR /app

COPY filalab/ ./filalab/
COPY --from=buildando /home/nonroot/.local /home/nonroot/.local
EXPOSE 8080
ENV MONGODB_URI="mongodb://mongo:27017"
ENTRYPOINT [ "python" ]
CMD ["-m", "filalab"]
