"""Envia solicitações pela API de negócio para exercícios de observabilidade."""

import argparse
from collections import Counter
import http.client
import json
import random
import time
from urllib.parse import urlsplit
from uuid import uuid4


CATEGORIES = ("acesso", "cadastro", "faturamento")
SCENARIOS = ("normal", "lento", "falha")
PROFILES = {
    "estavel": (100, 0, 0),
    "misto": (70, 20, 10),
    "incidente": (20, 30, 50),
}


def bounded_integer(lower, upper):
    def parse(value):
        number = int(value)
        if not lower <= number <= upper:
            raise argparse.ArgumentTypeError(f"escolha um número de {lower} a {upper}")
        return number

    return parse


def base_url(value):
    try:
        url = urlsplit(value)
        # A propriedade port valida o valor quando a URL inclui uma porta.
        _ = url.port
        valid = url.scheme in ("http", "https") and url.hostname and not (
            url.username is not None or url.password is not None or url.query or url.fragment
        )
    except ValueError:
        valid = False
    if not valid:
        raise argparse.ArgumentTypeError("informe uma URL base HTTP(S) sem credenciais, consulta ou fragmento")
    return url


def send_ticket(url, category, scenario, request_id, timeout):
    connection_type = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
    connection = connection_type(url.hostname, url.port, timeout=timeout)
    try:
        path = url.path.rstrip("/") + "/api/solicitacoes"
        body = json.dumps({"category": category, "scenario": scenario}).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "X-Request-ID": request_id,
            "Idempotency-Key": request_id,
        }
        connection.request("POST", path, body=body, headers=headers)
        with connection.getresponse() as response:
            return response.status
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", type=base_url, default="http://localhost:8080", help="URL base do FilaLab")
    parser.add_argument("--duracao", type=bounded_integer(1, 3600), default=300, help="segundos de execução, de 1 a 3600")
    parser.add_argument("--por-minuto", type=bounded_integer(1, 120), default=12, help="solicitações por minuto, de 1 a 120")
    parser.add_argument("--perfil", choices=PROFILES, default="misto", help="distribuição dos cenários")
    parser.add_argument("--semente", type=int, help="repete a sequência de categorias e cenários")
    args = parser.parse_args()
    rng = random.Random(args.semente)
    weights = PROFILES[args.perfil]
    print(f"Perfil {args.perfil} · normal {weights[0]}%, lento {weights[1]}%, falha {weights[2]}%.", flush=True)
    print(f"Ritmo de até {args.por_minuto}/min por {args.duracao}s. Ctrl+C para interromper.", flush=True)

    sent = Counter()
    accepted = 0
    deadline = time.monotonic() + args.duracao
    interval = 60 / args.por_minuto
    interrupted = False
    try:
        while (started := time.monotonic()) < deadline:
            category = rng.choice(CATEGORIES)
            scenario = rng.choices(SCENARIOS, weights=weights, k=1)[0]
            request_id = str(uuid4())
            sent[scenario] += 1
            try:
                status = send_ticket(args.url, category, scenario, request_id, min(5, deadline - started))
                accepted += status in (200, 201)
                outcome = f"HTTP {status}"
            except (OSError, http.client.HTTPException) as exc:
                outcome = f"erro de transporte ({type(exc).__name__})"
            print(f"{sent.total():04d}  {category}  {scenario}  {outcome}  request_id={request_id}", flush=True)
            delay = min(deadline, started + interval) - time.monotonic()
            if delay > 0:
                time.sleep(delay)
    except KeyboardInterrupt:
        interrupted = True
        print("\nEnvio interrompido.")

    print(f"Tentativas {sent.total()} · aceitas pela API {accepted} · sem confirmação {sent.total() - accepted}.")
    print("Cenários enviados • " + ", ".join(f"{scenario} {sent[scenario]}" for scenario in SCENARIOS))
    if interrupted:
        return 130
    return int(accepted != sent.total())


if __name__ == "__main__":
    raise SystemExit(main())
