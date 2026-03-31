import argparse
import json
import sys
from typing import List, Tuple

import httpx

DEFAULT_BROKERS = "1@localhost:8001,2@localhost:8002,3@localhost:8003,4@localhost:8004,5@localhost:8005"

#Le pasamos un string con los brokers y nos devuelve una lista de tuplas
def parse_brokers(raw: str) -> List[Tuple[str, str]]: 
    brokers: List[Tuple[str, str]] = []  
    for item in raw.split(","): #Separar por comas y eliminar espacios en blanco alrededor
        item = item.strip()
        if not item: #Si el elemento está vacío, lo ignora
            continue
        if "@" not in item:  #Valida si elf ormato es correcto
            raise ValueError(f"Invalid broker format: {item}")
        broker_id, hostport = item.split("@", 1)  #Separa el ID del puerto
        brokers.append((broker_id.strip(), f"http://{hostport.strip()}")) #Guarda una tupla
    return brokers


def main() -> int:
    parser = argparse.ArgumentParser(description="SSKafka client: delete topic") #crea el parser para leer argumentos desde la terminal
    parser.add_argument("topic_name", type=str)  #arg obligatorio: nombre del argumento a eliminar
    parser.add_argument( #arg opcional: lista de brokers que si no se especifica usa los default
        "-b",
        "--brokers",
        type=str,
        default=DEFAULT_BROKERS,
    )
    args = parser.parse_args() #para leer y procesar los args introducidos por el user

    try: #intenta convertir el string de brokers en una lista estructurada
        brokers = parse_brokers(args.brokers)
    except ValueError as e: #si el formato es incorrecto, lo muestra en el json y devuelve 1
        print(json.dumps({"detail": str(e)}))
        return 1

    last_response = None #guardará la última resp reecibida en algún broker

    for _broker_id, base_url in brokers: #recorre los brokers en orden hasta encontrar al lider
        try:
            response = httpx.delete( #envia la peticion delete al endpoint correspondiente
                f"{base_url}/admin/v1/topics/{args.topic_name}",
                timeout=5.0,
            )
            last_response = response
        except Exception: #si no se puede conectar con ese broker, va al siguiente
            continue

        if response.status_code == 421: #si el broker responde esto es pq no es lider y pasa al siguiente
            continue

        if response.status_code == 204: #si devuelve esto es pq ha sido borrado perfect
            return 0

        try: #para cualquier otra cosa, muestra el error que ha devuelto
            print(json.dumps(response.json(), indent=2))
        except Exception:
            print(response.text)

        return 1

    if last_response is None: #si no se ha podido conectar con ningun broker
        print(json.dumps({"detail": "could not reach any broker"}))
        return 1

    try: #si todos han devuelto 421 o algun error
        print(json.dumps(last_response.json(), indent=2))
    except Exception:
        print(last_response.text)

    return 1


if __name__ == "__main__":   #esto hace que si ejecuto directamente este script, se ejecute main()
    raise SystemExit(main())