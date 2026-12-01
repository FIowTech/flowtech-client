import os
import io
import csv
import sys
import json
import boto3
import signal
import socket
import psutil
import random
import threading
import speedtest
import mysql.connector
from getpass import getpass
from datetime import datetime
from dotenv import load_dotenv
from getmac import get_mac_address
from mysql.connector import Error, errorcode
from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    NoCredentialsError,
    PartialCredentialsError,
)
from apscheduler.schedulers.blocking import BlockingScheduler


load_dotenv()

INTERVALO_COLETA = 5
CAPTURAS_POR_CICLO = 20
DURACAO_CICLO = INTERVALO_COLETA * CAPTURAS_POR_CICLO

INTERVALO_SPEEDTEST = DURACAO_CICLO
INTERVALO_ENVIO_LOGS = DURACAO_CICLO


LOG_SEVERIDADE = {
    "info": "INFO",
    "aviso": "AVISO",
    "erro": "ERRO"
}

MAX_NUCLEOS = 16


_mac = get_mac_address()
if not _mac:
    raise SystemExit("Não foi possível obter o endereço MAC desta máquina.")
ENDERECO_MAC = _mac.upper()
ENDERECO_MAC_LIMPO = ENDERECO_MAC.replace(":", "")

LOG_DIR = "./flowtech-logs"

BUCKET_NOME = os.getenv("BUCKET_NAME")
BUCKET_PREFIXO = "01-bronze"
PREFIXO_METRICAS = f"{BUCKET_PREFIXO}/metricas"
PREFIXO_LOGS = f"{BUCKET_PREFIXO}/logs"


DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "3306")),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
    "database": os.getenv("DB_NAME"),
    "connection_timeout": 10,
}

CSV_BUFFER = io.StringIO()
CSV_WRITER = None
QTD_CAPTURAS = 0
ULTIMO_SPEEDTEST = {}

LOG_BUFFER = []
LOG_LOCK = threading.Lock()
CHAVES_ENVIADAS = set()

# Parâmetros exclusivos do perfil de simulação NORMAL.
PERFIL_EXECUCAO = "normal"
PERFIL_LIMITE = 55.0
PERFIL_FAIXAS = {
    "cpu_uso_pct": (25.0, 55.0),
    "cpu_freq_pct": (40.0, 70.0),
    "ram_uso_pct": (35.0, 55.0),
    "swap_uso_pct": (10.0, 45.0),
    "disco_uso_pct": (30.0, 55.0),
    "download_fator": (0.45, 0.95),
    "upload_fator": (0.40, 0.90),
    "latencia_mult": (0.8, 1.8),
    "latencia_abs": (8.0, 80.0),
}
ESTADO_SIMULACAO = {}


def main():
    print("=== [ FlowTech Soluções Tecnológicas ] ===")


    if not BUCKET_NOME:
        gerar_log("erro", "Variável BUCKET_NAME não definida no .env")
        return

    if not credenciais_aws_validas():
        return


    print("Autentique-se:")

    email = input("E-mail: ")
    senha = getpass("Senha: ", echo_char="*")

    usuario = autenticar(email, senha)
    if not usuario:
        gerar_log("info", "Encerrando programa...")
        return


    embarcado = buscar_embarcado(endereco_mac=ENDERECO_MAC, empresa_id=usuario["empresa_id"])
    if not embarcado:
        gerar_log("info", "Encerrando programa...")
        return


    if embarcado["status"] == 0:
        gerar_log("info", "O embarcado está desativado no sistema. Altere o status pela dashboard")
        gerar_log("info", "Encerrando programa...")
        return


    iniciar_monitoramento()


def mensagem_erro(err):
    if err.errno == errorcode.ER_ACCESS_DENIED_ERROR:
        return "Usuário ou senha do banco inválidos."
    if err.errno == errorcode.ER_BAD_DB_ERROR:
        return f"Banco '{DB_CONFIG.get("database")}' não existe."
    if err.errno in (errorcode.CR_CONN_ERROR,
        errorcode.CR_CONNECTION_ERROR,
        errorcode.CR_SERVER_GONE_ERROR,
        errorcode.CR_SERVER_LOST):
        return "Não foi possível conectar ao servidor MySQL (host/porta/rede)."
    return f"Erro inesperado no banco ({err.errno}): {err.msg}"

def credenciais_aws_validas():
    try:
        boto3.client("sts").get_caller_identity()
        return True
    except (NoCredentialsError, PartialCredentialsError):
        gerar_log("erro", "Credenciais AWS ausentes ou incompletas. Encerrando programa.")
        return False
    except ClientError as err:
        codigo = err.response.get("Error", {}).get("Code", "Unknown")
        gerar_log("erro", f"Credenciais AWS inválidas/expiradas ({codigo}). Encerrando programa.")
        return False
    except BotoCoreError as err:
        gerar_log("erro", f"Falha ao validar credenciais AWS: {err}. Encerrando programa.")
        return False


def gerar_log(severidade: str, msg: str, print_log: bool = True):


    now = datetime.now()
    timestamp = f"{now:%Y-%m-%d %H:%M:%S}"
    nivel = LOG_SEVERIDADE.get(severidade, "INFO")


    log = f"[{timestamp}] [{nivel}] {msg}"


    os.makedirs(LOG_DIR, exist_ok=True)
    nome_arquivo = f"{ENDERECO_MAC_LIMPO}_{now:%Y%m%d}.log"
    with open(f"{LOG_DIR}/{nome_arquivo}", "a", encoding="utf-8") as f:
        f.write(log + "\n")


    registro = {
        "timestamp": timestamp,
        "endereco_mac": ENDERECO_MAC,
        "severidade": nivel,
        "mensagem": msg,
    }


    with LOG_LOCK:
        LOG_BUFFER.append(json.dumps(registro, ensure_ascii=False))


    if print_log:
        print(log)


def autenticar(email: str, senha: str):
    sql = "SELECT empresa_id, nome FROM usuario WHERE email = %s AND senha = SHA2(%s, 256)"

    conn = None
    cursor = None
    try:


        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor(dictionary=True)


        cursor.execute(sql, (email, senha))


        usuario = cursor.fetchone()


        if usuario is None:
            gerar_log(
                "erro",
                "Nenhum usuário com as credenciais fornecidas pôde ser encontrado",
            )
            return None


        gerar_log(
            "info", f"Autenticação concluída. Seja bem-vindo {usuario['nome']}"
        )
        return usuario
    finally:


        if cursor is not None:
            cursor.close()
        if conn is not None and conn.is_connected():
            conn.close()


def buscar_embarcado(endereco_mac: str, empresa_id: str):
    sql = "SELECT * FROM embarcado WHERE endereco_mac = %s AND empresa_id = %s"

    conn = None
    cursor = None
    try:


        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor(dictionary=True)


        cursor.execute(sql, (endereco_mac, empresa_id))


        resultado = cursor.fetchone()


        if resultado is None:
            gerar_log("erro", "O embarcado não foi cadastrado pela sua empresa")
            return None


        gerar_log("info", "O embarcado está cadastrado. Prosseguindo...")
        return resultado
    finally:


        if cursor is not None:
            cursor.close()
        if conn is not None and conn.is_connected():
            conn.close()


def iniciar_monitoramento():
    gerar_log("info", "Iniciando coleta de métricas do embarcado...")


    scheduler = BlockingScheduler()
    now = datetime.now()


    scheduler.add_job(
        coletar_metricas, "interval", seconds=INTERVALO_COLETA, next_run_time=now,
        max_instances=1, coalesce=True, misfire_grace_time=INTERVALO_COLETA,
    )


    scheduler.add_job(
        atualizar_speedtest, "interval", seconds=INTERVALO_SPEEDTEST, next_run_time=now,
        max_instances=1, coalesce=True, misfire_grace_time=INTERVALO_SPEEDTEST,
    )


    scheduler.add_job(
        enviar_logs, "interval", seconds=INTERVALO_ENVIO_LOGS,
        max_instances=1, coalesce=True, misfire_grace_time=INTERVALO_ENVIO_LOGS,
    )


    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    try:

        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        gerar_log("info", "Encerrando monitoramento...")
    finally:

        if scheduler.running:
            scheduler.shutdown(wait=True)


        if QTD_CAPTURAS > 0:
            gerar_log("info", "Enviando capturas restantes ao S3...")
            enviar_metricas()

def _limitar(valor: float, minimo: float, maximo: float):
    return max(minimo, min(maximo, valor))

# Gera variação suave entre ciclos para evitar saltos artificiais.
def _valor_suavizado(chave: str, minimo: float, maximo: float, ganho_min: float = 0.25, ganho_max: float = 0.60):
    alvo = random.uniform(minimo, maximo)
    anterior = ESTADO_SIMULACAO.get(chave)

    if anterior is None:
        novo = alvo
    else:
        fator = random.uniform(ganho_min, ganho_max)
        novo = anterior + (alvo - anterior) * fator

    novo = _limitar(novo, minimo, maximo)
    ESTADO_SIMULACAO[chave] = novo
    return novo

def _simular_speedtest_ruim(download, upload, latencia):
    ref_download = download if isinstance(download, (int, float)) and download > 0 else 50_000_000.0
    ref_upload = upload if isinstance(upload, (int, float)) and upload > 0 else 20_000_000.0
    ref_latencia = latencia if isinstance(latencia, (int, float)) and latencia > 0 else 25.0

    download_ruim = _valor_suavizado(
        "download_bps",
        max(2_000_000.0, ref_download * PERFIL_FAIXAS["download_fator"][0]),
        max(5_000_000.0, ref_download * PERFIL_FAIXAS["download_fator"][1]),
    )
    upload_ruim = _valor_suavizado(
        "upload_bps",
        max(1_000_000.0, ref_upload * PERFIL_FAIXAS["upload_fator"][0]),
        max(2_000_000.0, ref_upload * PERFIL_FAIXAS["upload_fator"][1]),
    )

    lat_min = max(PERFIL_FAIXAS["latencia_abs"][0], ref_latencia * PERFIL_FAIXAS["latencia_mult"][0])
    lat_max = min(PERFIL_FAIXAS["latencia_abs"][1], ref_latencia * PERFIL_FAIXAS["latencia_mult"][1])
    if lat_min > lat_max:
        lat_min, lat_max = lat_max, lat_min

    latencia_ruim = _valor_suavizado("latencia_ms", lat_min, lat_max)

    return round(max(1.0, download_ruim), 2), round(max(1.0, upload_ruim), 2), round(max(1.0, latencia_ruim), 2)


def medir_velocidade():
    # No perfil de simulação, o speedtest real é pulado.
    return None, None, None


def atualizar_speedtest():
    resultado = medir_velocidade()
    if resultado[0] is not None:
        ULTIMO_SPEEDTEST["resultado"] = resultado


def coletar_metricas():

    global QTD_CAPTURAS

    try:


        for _ in psutil.process_iter(["cpu_percent"]):
            pass


        qtd_cpu_fisica = psutil.cpu_count(logical=False)
        qtd_cpu_logica = psutil.cpu_count(logical=True)

        cpu_uso_por_nucleo = psutil.cpu_percent(percpu=True, interval=1)


        cpu_uso = sum(cpu_uso_por_nucleo) / len(cpu_uso_por_nucleo)

        cpu_freq = psutil.cpu_freq()
        cpu_freq_uso = cpu_freq.current if cpu_freq else None
        cpu_freq_total = cpu_freq.max if cpu_freq else None

        load_1m, load_5m, load_15m = psutil.getloadavg()


        ram = psutil.virtual_memory()
        ram_uso = ram.used
        ram_total = ram.total
        ram_uso_pct = ram.percent

        swp = psutil.swap_memory()
        swap_uso = swp.used
        swap_total = swp.total
        swap_uso_pct = swp.percent


        disco = psutil.disk_usage("/")
        disco_uso = disco.used
        disco_total = disco.total
        disco_uso_pct = disco.percent


        processos = [
            p.info
            for p in psutil.process_iter(["pid", "name", "cpu_percent", "memory_percent"])
        ]
        qtd_processos = len(processos)

        maior_processo_cpu = max(processos, key=lambda p: p["cpu_percent"] or 0.0)
        maior_processo_mem = max(processos, key=lambda p: p["memory_percent"] or 0.0)


        net_io = psutil.net_io_counters()
        bytes_enviados = net_io.bytes_sent
        bytes_recebidos = net_io.bytes_recv

        pacotes_enviados = net_io.packets_sent
        pacotes_recebidos = net_io.packets_recv

        pacotes_perdidos_saindo = net_io.dropout
        pacotes_perdidos_chegando = net_io.dropin

        qtd_erros_enviando = net_io.errout
        qtd_erros_recebendo = net_io.errin


        download, upload, latencia = ULTIMO_SPEEDTEST.pop("resultado", (None, None, None))

        # Ajusta os campos-chave para comportamento NORMAL.
        cpu_uso_base = _valor_suavizado("cpu_uso_pct", *PERFIL_FAIXAS["cpu_uso_pct"])
        cpu_uso_por_nucleo = [
            round(_limitar(cpu_uso_base + random.uniform(-5.0, 5.0), 0.0, PERFIL_LIMITE), 2)
            for _ in cpu_uso_por_nucleo
        ]
        cpu_uso = round(sum(cpu_uso_por_nucleo) / len(cpu_uso_por_nucleo), 2)

        if not cpu_freq_total or cpu_freq_total <= 0:
            cpu_freq_total = cpu_freq_uso if cpu_freq_uso and cpu_freq_uso > 0 else 2400.0
        cpu_freq_pct = _valor_suavizado("cpu_freq_pct", *PERFIL_FAIXAS["cpu_freq_pct"])
        cpu_freq_uso = round(max(1.0, cpu_freq_total * (cpu_freq_pct / 100.0)), 2)

        ram_uso_pct = round(_valor_suavizado("ram_uso_pct", *PERFIL_FAIXAS["ram_uso_pct"]), 2)
        ram_uso = int(ram_total * (ram_uso_pct / 100.0))

        if swap_total and swap_total > 0:
            swap_uso_pct = round(_valor_suavizado("swap_uso_pct", *PERFIL_FAIXAS["swap_uso_pct"]), 2)
            swap_uso = int(swap_total * (swap_uso_pct / 100.0))
        else:
            swap_uso_pct = 0.0
            swap_uso = 0

        disco_uso_pct = round(_valor_suavizado("disco_uso_pct", *PERFIL_FAIXAS["disco_uso_pct"]), 2)
        disco_uso = int(disco_total * (disco_uso_pct / 100.0))

        download, upload, latencia = _simular_speedtest_ruim(download, upload, latencia)


        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")


        ip = socket.gethostbyname(socket.gethostname())


        captura = {
            "timestamp": timestamp,
            "endereco_mac": ENDERECO_MAC,
            "ip": ip,

            "cpu_uso_pct": cpu_uso,
            "qtd_cpu_fisica": qtd_cpu_fisica,
            "qtd_cpu_logica": qtd_cpu_logica,
            "cpu_freq": cpu_freq_uso,
            "cpu_freq_total": cpu_freq_total,
            "load_avg_1m": load_1m,
            "load_avg_5m": load_5m,
            "load_avg_15m": load_15m,

            "ram_uso": ram_uso,
            "ram_uso_pct": ram_uso_pct,
            "ram_total": ram_total,

            "swap_uso": swap_uso,
            "swap_uso_pct": swap_uso_pct,
            "swap_total": swap_total,

            "disco_uso": disco_uso,
            "disco_uso_pct": disco_uso_pct,
            "disco_total": disco_total,

            "qtd_processos": qtd_processos,
            "maior_processo_cpu": maior_processo_cpu["name"],
            "maior_processo_cpu_pct": maior_processo_cpu["cpu_percent"],
            "maior_processo_ram": maior_processo_mem["name"],
            "maior_processo_ram_pct": maior_processo_mem["memory_percent"],

            "download_bps": download,
            "upload_bps": upload,
            "latencia_ms": latencia,

            "bytes_enviados": bytes_enviados,
            "bytes_recebidos": bytes_recebidos,
            "pacotes_enviados": pacotes_enviados,
            "pacotes_recebidos": pacotes_recebidos,
            "pacotes_perdidos_saindo": pacotes_perdidos_saindo,
            "pacotes_perdidos_chegando": pacotes_perdidos_chegando,
        }


        for i in range(MAX_NUCLEOS):
            captura[f"cpu_{i + 1}"] = cpu_uso_por_nucleo[i] if i < len(cpu_uso_por_nucleo) else None


        adicionar_captura(captura)
        gerar_log("info", f"Coleta realizada com sucesso ({QTD_CAPTURAS}/{CAPTURAS_POR_CICLO} no buffer)")


        if QTD_CAPTURAS >= CAPTURAS_POR_CICLO:
            enviar_metricas()
    except Exception as e:


        gerar_log("erro", f"Falha na coleta de métricas: {e}")


def adicionar_captura(captura: dict):

    global CSV_WRITER, QTD_CAPTURAS


    if CSV_WRITER is None:


        CSV_WRITER = csv.DictWriter(CSV_BUFFER, fieldnames=list(captura.keys()), delimiter=";", lineterminator="\n")
        CSV_WRITER.writeheader()


    CSV_WRITER.writerow(captura)
    QTD_CAPTURAS += 1


def limpar_buffer():
    global CSV_BUFFER, CSV_WRITER, QTD_CAPTURAS

    CSV_BUFFER = io.StringIO()
    CSV_WRITER = None
    QTD_CAPTURAS = 0


def chave_unica(chave: str):

    base, extensao = os.path.splitext(chave)

    candidata = chave
    n = 2


    while candidata in CHAVES_ENVIADAS:
        candidata = f"{base}_{n}{extensao}"
        n += 1


    return candidata


def enviar_para_s3(prefixo: str, sufixo_nome: str, conteudo: str, content_type: str):

    if not BUCKET_NOME:
        return None


    now = datetime.now()


    nome_arquivo = f"{ENDERECO_MAC_LIMPO}_{now:%H%M}_{sufixo_nome}"
    object_key = chave_unica(
        f"{prefixo.strip('/')}"
        f"/ano={now:%Y}/mes={now:%m}/dia={now:%d}/hora={now:%H}"
        f"/{nome_arquivo}"
    )

    try:


        s3 = boto3.client("s3")
        s3.put_object(
            Bucket=BUCKET_NOME,
            Key=object_key,
            Body=conteudo.encode("utf-8"),
            ContentType=content_type,
        )
    except (BotoCoreError, ClientError) as e:
        gerar_log("erro", f"Falha ao enviar {nome_arquivo} ao S3: {e}")
        return None


    CHAVES_ENVIADAS.add(object_key)
    return object_key


def enviar_metricas():

    chave = enviar_para_s3(PREFIXO_METRICAS, "captura.csv", CSV_BUFFER.getvalue(), "text/csv")


    if chave is None:
        return False


    gerar_log("info", f"Arquivo s3://{BUCKET_NOME}/{chave} enviado com sucesso ({QTD_CAPTURAS} capturas)")
    limpar_buffer()
    return True


def enviar_logs():


    with LOG_LOCK:

        registros = LOG_BUFFER[:]
        LOG_BUFFER.clear()


    if not registros:
        return True


    chave = enviar_para_s3(PREFIXO_LOGS, "log.jsonl", "\n".join(registros) + "\n", "application/x-ndjson")


    if chave is None:
        with LOG_LOCK:
            LOG_BUFFER[0:0] = registros
        return False


    gerar_log("info", f"Arquivo s3://{BUCKET_NOME}/{chave} enviado com sucesso ({len(registros)} registros)")
    return True


if __name__ == "__main__":
    try:
        main()
    except Error as err:
        gerar_log("erro", mensagem_erro(err))
    finally:
        enviar_logs()
