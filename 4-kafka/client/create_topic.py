import argparse
import json
import sys
from typing import List, Tuple

import httpx


DEFAULT_BROKERS = "1@localhost:8001,2@localhost:8002,3@localhost:8003,4@localhost:8004,5@localhost:8005"

#Le pasamos un string con los brokers y nos devuelve una lista de tuplas
def parse_brokers(raw: str) -> List[Tuple[str, str]]:
    """
    "1@localhost:8001,2@localhost:8002" -> [("1","http://localhost:8001"), ...]  #formato entrada/salida
    """
    brokers: List[Tuple[str, str]] = []
    for item in raw.split(","): #Separar por comas y eliminar espacios en blanco alrededor
        item = item.strip()
        if not item:  #Si el elemento está vacío, lo ignora
            continue
        if "@" not in item: #Valida si el formato es correcto
            raise ValueError(f"Invalid broker format: {item}. Expected like 1@localhost:8001")
        broker_id, hostport = item.split("@", 1) #Separa el ID del puerto
        brokers.append((broker_id.strip(), f"http://{hostport.strip()}")) #Guarda una tupla
    return brokers


def post_create_topic(base_url: str, topic_name: str, partition_count: int) -> httpx.Response:
    url = f"{base_url}/admin/v1/topics"   #Construe la URL completa del endpoint
    payload = {"topic_name": topic_name, "partition_count": partition_count}  #Define el json que se enviará en la petición
    return httpx.post(url, json=payload, timeout=5.0)  #Hace una petición POST(envía json y devuelve respuesta)
  
#devuelve 0(éxito) o 1(error)
def main() -> int: 
    parser = argparse.ArgumentParser(description="SSKafka client: create a topic") #Crea el objeto que se va aencargar de leer e interpretar los argumentos que el usuario escriba en la terminal
    parser.add_argument("topic_name", help="name of the topic")
    parser.add_argument("-p", "--partitions", type=int, default=3, help="number of partitions (default: 3)")
    parser.add_argument(
        "-b",
        "--brokers",
        type=str,
        default=DEFAULT_BROKERS,
        help=f'broker list like "{DEFAULT_BROKERS}"',
    )
    args = parser.parse_args() #Parsea los args introducidos en consola

    try:
        brokers = parse_brokers(args.brokers) #convierte el strinf en una lista estructurada
    except ValueError as e: #Si es inválido, te devuelve 1
        print(json.dumps({"detail": str(e)}))
        return 1

    #Intentamos crear topic en brokers (en orden y debe acabar en el líder)
    last_resp: httpx.Response | None = None #Guarda la última respuesta recibida

    for _broker_id, base_url in brokers:  #Recorre todos los brokers en orden
        try: #intenta hacer la petición al broker actual
            resp = post_create_topic(base_url, args.topic_name, args.partitions)
            last_resp = resp
        except Exception as e:
            last_resp = None   #si no se puede conectar, seguimos probando otros brokers (significa que no es el líder)
            continue

        if resp.status_code == 421: #si el broker no es líder (421), probamos el siguiente
            continue

        try: #si nos da cualquier otra respuesta, la devolvemos tal cual
            print(json.dumps(resp.json(), indent=2))
        except Exception:
            print(resp.text)

        return 0 if resp.status_code == 201 else 1

    if last_resp is None: #si no ha conectado a ninguno, error
        print(json.dumps({"detail": "could not reach any broker"}))
        return 1

    try: #si todos han dado 421, error y te imprime la última respuesta
        print(json.dumps(last_resp.json(), indent=2))
    except Exception:
        print(last_resp.text)
    return 1


if __name__ == "__main__":   #esto hace que si ejecuto directamente este script, se ejecute main()
    raise SystemExit(main())