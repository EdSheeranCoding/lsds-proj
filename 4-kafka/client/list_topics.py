import argparse
import json
import sys
from typing import List, Tuple

import httpx

DEFAULT_BROKERS = "1@localhost:8001,2@localhost:8002,3@localhost:8003,4@localhost:8004,5@localhost:8005"

#esto es lo mismo que en los otros scripts
def parse_brokers(raw: str) -> List[Tuple[str, str]]:
    brokers: List[Tuple[str, str]] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if "@" not in item:
            raise ValueError(f"Invalid broker format: {item}. Expected like 1@localhost:8001")
        broker_id, hostport = item.split("@", 1)
        brokers.append((broker_id.strip(), f"http://{hostport.strip()}"))
    return brokers


def main() -> int:
    parser = argparse.ArgumentParser(description="SSKafka client: list topics") #crea el parser para leer argumentos desde la terminal
    parser.add_argument( #arg opcional: lista de brokers que si no se especifica usa los default
        "-b",
        "--brokers",
        type=str,
        default=DEFAULT_BROKERS,
        help=f'broker list like "{DEFAULT_BROKERS}"',
    )
    args = parser.parse_args() #para leer y procesar los args introducidos por el user

    try: #intenta convertir el string de brokers en una lista estructurada
        brokers = parse_brokers(args.brokers)
    except ValueError as e:   #si el formato es incorrecto, lo muestra en el json y devuelve 1
        print(json.dumps({"detail": str(e)}))
        return 1

    last_response = None  #guardará la última resp reecibida en algún broker

    for _broker_id, base_url in brokers:   #envia la peticion GET al endpoint para listar topics
        try: 
            response = httpx.get(f"{base_url}/admin/v1/topics", timeout=5.0)
            last_response = response
        except Exception:  #si no se puede conectar con ese broker, va al siguiente
            continue

        if response.status_code == 421:  #si el broker responde esto es pq no es lider y pasa al siguiente
            continue

        try:  #intenta imprimir la respuesta en formato json
            print(json.dumps(response.json(), indent=2))
        except Exception: #pero si no es formato json válido, imprime el texto tal cual
            print(response.text)

        return 0 if response.status_code == 200 else 1 #si el codigo es 200 (ok) sino 1(error)

    if last_response is None:
        print(json.dumps({"detail": "could not reach any broker"}))
        return 1

    try:#si todos han devuelto 421 o algun error
        print(json.dumps(last_response.json(), indent=2))
    except Exception:
        print(last_response.text)
    return 1


if __name__ == "__main__":  #esto hace que si ejecuto directamente este script, se ejecute main()
    raise SystemExit(main())