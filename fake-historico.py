import os
import io
import csv
import json
import math
import time
import random
import boto3
from datetime import datetime, timedelta
from dotenv import load_dotenv
from botocore.exceptions import BotoCoreError, ClientError

# Carrega variáveis do .env (BUCKET_NAME, AWS_ACCESS_KEY_ID, etc.)
load_dotenv()

# === CONFIGURAÇÕES DA SIMULAÇÃO === #
BUCKET_NOME = os.getenv("BUCKET_NAME")
PREFIXO_METRICAS = "01-bronze/metricas"
PREFIXO_LOGS = "01-bronze/logs"

DIAS_HISTORICO = 1
INTERVALO_COLETA_SEG = 5         # 5s entre cada linha dentro do mesmo CSV
CAPTURAS_POR_CICLO = 20          # 20 linhas por CSV (janela ativa de 95s)
INTERVALO_ENTRE_CSVS_SEG = 360   # 6 minutos (360s) entre o início de um CSV e o próximo (~10 CSVs/hora)
MAX_NUCLEOS = 16

# Controle de vazão:
# - Use 0.0 se estiver gerando num bucket de Staging (sem gatilho Lambda)
# - Use 0.15 se estiver enviando direto no bucket oficial com gatilho Lambda
DELAY_ENTRE_CICLOS = 0.0
ARQUIVO_CHECKPOINT = "checkpoint_historico_s3.txt"

# Hardware padrão do modelo PADR-SR1980
HW_SPEC = {
    "cpu_fisica": 8,
    "cpu_logica": 16,                       # Preenche cpu_1 até cpu_16
    "cpu_freq_max": 3400.0,                 # 3.4 GHz (limite de alerta = 3.0 GHz -> 3000 MHz)
    "ram_total": 16 * 1024**3,              # 16 GB
    "swap_total": 4 * 1024**3,              # 4 GB
    "disco_total": 512 * 1024**3,           # 512 GB
}

# As 6 máquinas cadastradas no banco e seus perfis comportamentais
MAQUINAS = [
    {
        "mac": "00:93:37:45:D2:B5",
        "apelido": "SRV-BR101-414",
        "ip": "10.10.1.14",
        "perfil": "estavel",
        "seed": 101,
    },
    {
        "mac": "24:B2:B9:31:31:E5",
        "apelido": "SRV-BR101-447",
        "ip": "10.10.1.47",
        "perfil": "critico_crescente",
        "seed": 202,
    },
    {
        "mac": "50:FE:0C:25:F4:8D",
        "apelido": "SRV-BR116-231",
        "ip": "10.10.2.31",
        "perfil": "picos_severos",
        "seed": 303,
    },
    {
        "mac": "5C:CD:5B:E5:3D:E1",
        "apelido": "SRV-BR333-110",
        "ip": "10.10.3.10",
        "perfil": "escada_degradacao",
        "seed": 404,
    },
    {
        "mac": "8C:B0:E9:BC:12:F3",
        "apelido": "SRV-BR333-179",
        "ip": "10.10.3.79",
        "perfil": "estavel",
        "seed": 505,
    },
    {
        "mac": "DC:1B:A1:FE:BB:04",
        "apelido": "SRV-BR160-029",
        "ip": "10.10.4.29",
        "perfil": "picos_moderados",
        "seed": 606,
    },
]

PROCESSOS_NORMAIS = ["python3", "flowtech-agent", "systemd", "dockerd", "node", "mysql"]
PROCESSOS_PESADOS = ["python3", "java", "ffmpeg", "postgres", "dockerd"]


def carregar_checkpoint() -> set:
    if not os.path.exists(ARQUIVO_CHECKPOINT):
        return set()
    with open(ARQUIVO_CHECKPOINT, "r", encoding="utf-8") as f:
        return {linha.strip() for linha in f if linha.strip()}


def salvar_checkpoint(chave: str):
    with open(ARQUIVO_CHECKPOINT, "a", encoding="utf-8") as f:
        f.write(chave + "\n")


def criar_registro_log(dt: datetime, mac: str, severidade: str, msg: str) -> str:
    registro = {
        "timestamp": dt.strftime("%Y-%m-%d %H:%M:%S"),
        "endereco_mac": mac,
        "severidade": severidade,
        "mensagem": msg,
    }
    return json.dumps(registro, ensure_ascii=False)


def estado_normal_padrao() -> dict:
    return {
        "cpu": "normal",
        "freq": "normal",
        "ram": "normal",
        "swap": "normal",
        "down": "normal",
        "up": "normal",
        "lat": "normal",
        "intensidade": 0.0,
    }


def atualizar_maquina_incidentes(
    maquina_estado: dict,
    perfil: str,
    progresso_mes: float,
    dt: datetime,
    rng: random.Random,
) -> dict:
    """
    Controla incidentes na escala de HORAS (10 ciclos = 1 hora), garantindo blocos
    bem visíveis nos gráficos de 30 dias, sempre com início, fim e recuperação.
    """
    # 1. Se já existe um incidente em andamento, consome 1 ciclo de duração
    if maquina_estado["ciclos_restantes"] > 0:
        maquina_estado["ciclos_restantes"] -= 1
        if maquina_estado["ciclos_restantes"] == 0:
            maquina_estado["estados_ativos"] = estado_normal_padrao()
        return maquina_estado["estados_ativos"]

    # 2. Se está em cooldown (recuperação obrigatória), apenas decrementa
    if maquina_estado["cooldown_restante"] > 0:
        maquina_estado["cooldown_restante"] -= 1
        return estado_normal_padrao()

    # 3. Período saudável garantido no início do mês (~36h a 48h limpas no Dia 1)
    if perfil in ("estavel", "escada_degradacao", "picos_moderados") and progresso_mes < 0.06:
        return estado_normal_padrao()
    if perfil in ("critico_crescente", "picos_severos") and progresso_mes < 0.03:
        return estado_normal_padrao()

    hora = dt.hour
    eh_pico_horario = (11 <= hora <= 14) or (17 <= hora <= 20)
    eh_fim_de_semana = dt.weekday() >= 5

    novo_estado = estado_normal_padrao()
    disparou = False
    duracao_ciclos = 10      # 10 ciclos = 1 hora
    cooldown_ciclos = 100    # 100 ciclos = 10 horas
    intensidade = 0.0

    def aplicar_componentes(lista_comps: list, prob_critico: float):
        for comp in lista_comps:
            novo_estado[comp] = "critico" if rng.random() < prob_critico else "alerta"

    if perfil == "estavel":
        # Ocorre poucas vezes no mês (horário de pico), dura de 30min a 1h30 (5 a 15 ciclos)
        prob = 0.006 if (eh_pico_horario and not eh_fim_de_semana) else 0.0003
        if rng.random() < prob:
            disparou = True
            duracao_ciclos = rng.randint(5, 15)        # 30min a 1h30
            cooldown_ciclos = rng.randint(240, 480)    # 24h a 48h totalmente saudável
            intensidade = rng.uniform(0.15, 0.35)
            escolha = rng.choice(["cpu", "ram", "lat", "down", "cpu+freq"])
            aplicar_componentes(escolha.split("+"), prob_critico=0.05)

    elif perfil == "critico_crescente":
        # Incidentes que começam durando ~1h30 e chegam a durar 6h-12h no fim do mês,
        # mas sempre com janelas de recuperação entre eles
        prob = 0.015 + (0.06 * progresso_mes)
        if eh_pico_horario:
            prob += 0.015

        if rng.random() < prob:
            disparou = True
            min_ciclos = 15 + int(progresso_mes * 45)      # de 1h30 (15) até 6h (60)
            max_ciclos = 30 + int(progresso_mes * 90)      # de 3h00 (30) até 12h (120)
            duracao_ciclos = rng.randint(min_ciclos, max_ciclos)

            cooldown_min = max(40, int(180 * (1.0 - progresso_mes * 0.75)))  # mínimo 4h de recuperação
            cooldown_ciclos = rng.randint(cooldown_min, cooldown_min + 60)
            intensidade = min(1.0, 0.30 + (0.70 * progresso_mes))

            combos = [
                ["cpu", "freq"],
                ["ram", "swap"],
                ["down", "up", "lat"],
                ["cpu", "freq", "ram"],
                ["cpu", "ram", "lat"],
                ["cpu", "freq", "ram", "swap", "lat"],
            ]
            idx_max = min(len(combos), 2 + int(progresso_mes * 4.5))
            prob_critico = 0.25 + (0.65 * progresso_mes)
            aplicar_componentes(rng.choice(combos[:idx_max]), prob_critico=prob_critico)

    elif perfil == "picos_severos":
        # Surtos intensos e bem visíveis de 2h a 5h (20 a 50 ciclos), seguidos de 18h a 36h normais
        onda = math.sin(dt.timestamp() / 14400.0 + 1.3)
        prob = 0.025 if onda > 0.85 else 0.002
        if rng.random() < prob:
            disparou = True
            duracao_ciclos = rng.randint(20, 50)       # 2h a 5h de pico severo
            cooldown_ciclos = rng.randint(180, 360)    # 18h a 36h normal
            intensidade = rng.uniform(0.75, 1.0)
            combos_pico = [
                ["cpu", "freq", "ram"],
                ["down", "up", "lat"],
                ["cpu", "freq", "down", "lat"],
                ["ram", "swap", "cpu"],
            ]
            aplicar_componentes(rng.choice(combos_pico), prob_critico=0.80)

    elif perfil == "escada_degradacao":
        # Degraus semanais bem marcados em duração e frequência:
        # Sem 1: 1h | Sem 2: 2h | Sem 3: 4h | Sem 4: 6h a 8h
        degrau = min(3, int(progresso_mes * 4))
        probs_degrau = [0.003, 0.010, 0.025, 0.050]
        duracoes_degrau = [(8, 12), (15, 25), (30, 50), (60, 80)]
        cooldowns_degrau = [(300, 420), (180, 260), (90, 150), (50, 90)]
        probs_critico_degrau = [0.05, 0.25, 0.55, 0.85]

        if rng.random() < probs_degrau[degrau]:
            disparou = True
            duracao_ciclos = rng.randint(*duracoes_degrau[degrau])
            cooldown_ciclos = rng.randint(*cooldowns_degrau[degrau])
            intensidade = 0.25 + (degrau * 0.25)

            if degrau == 0:
                aplicar_componentes([rng.choice(["cpu", "lat"])], probs_critico_degrau[degrau])
            elif degrau == 1:
                aplicar_componentes(rng.choice([["cpu", "freq"], ["ram"], ["down", "lat"]]), probs_critico_degrau[degrau])
            elif degrau == 2:
                aplicar_componentes(rng.choice([["ram", "swap"], ["cpu", "freq", "ram"], ["down", "up", "lat"]]), probs_critico_degrau[degrau])
            else:
                aplicar_componentes(rng.choice([["cpu", "freq", "ram", "swap"], ["cpu", "ram", "down", "lat"]]), probs_critico_degrau[degrau])

    elif perfil == "picos_moderados":
        # Incidentes de 1h30 a 3h em dias úteis, espaçados por 18h a 36h
        prob = 0.010 if (eh_pico_horario and not eh_fim_de_semana) else 0.001
        if rng.random() < prob:
            disparou = True
            duracao_ciclos = rng.randint(15, 30)       # 1h30 a 3h
            cooldown_ciclos = rng.randint(180, 360)    # 18h a 36h saudável
            intensidade = rng.uniform(0.45, 0.70)
            aplicar_componentes(rng.choice([["down", "lat"], ["cpu", "freq"], ["ram", "swap"], ["up", "lat"]]), prob_critico=0.35)

    if disparou:
        novo_estado["intensidade"] = intensidade
        maquina_estado["estados_ativos"] = novo_estado
        maquina_estado["ciclos_restantes"] = duracao_ciclos - 1
        maquina_estado["cooldown_restante"] = cooldown_ciclos
        return novo_estado

    return estado_normal_padrao()


def gerar_linha_captura(
    maquina: dict,
    dt: datetime,
    estado_rede_acumulado: dict,
    estados: dict,
    incluir_speedtest: bool,
    progresso_mes: float,
    rng: random.Random,
) -> dict:
    sev = estados["intensidade"]
    hora_fator = 1.15 if (9 <= dt.hour <= 19 and dt.weekday() < 5) else 0.80

    # --- CPU (Limite max = 90% | Alerta >= 63% | Crítico > 90%) ---
    if estados["cpu"] == "critico":
        cpu_uso = rng.uniform(90.5, 95.5 + 4.3 * sev)
    elif estados["cpu"] == "alerta":
        cpu_uso = rng.uniform(64.0, 88.5)
    else:
        base_cpu = 18.0 * hora_fator
        if maquina["perfil"] == "escada_degradacao":
            base_cpu += progresso_mes * 20.0
        elif maquina["perfil"] == "critico_crescente":
            base_cpu += progresso_mes * 22.0
        cpu_uso = min(55.0, max(5.0, rng.gauss(base_cpu, 4.5)))

    qtd_logica = HW_SPEC["cpu_logica"]
    nucleos = [
        round(min(100.0, max(1.0, cpu_uso + rng.uniform(-6.0, 6.0))), 1)
        for _ in range(qtd_logica)
    ]
    cpu_uso_media = round(sum(nucleos) / len(nucleos), 2)

    # --- CPU FREQ (Limite max = 3000 MHz | Alerta >= 2100 MHz | Crítico > 3000 MHz) ---
    if estados["freq"] == "critico" or cpu_uso_media > 91.0:
        cpu_freq = round(rng.uniform(3010.0, HW_SPEC["cpu_freq_max"]), 1)
    elif estados["freq"] == "alerta" or cpu_uso_media >= 63.0:
        cpu_freq = round(rng.uniform(2120.0, 2970.0), 1)
    else:
        cpu_freq = round(rng.uniform(1350.0, 1980.0), 1)

    load_base = round((cpu_uso_media / 100.0) * qtd_logica, 2)

    # --- MEMÓRIA RAM (Limite max = 90% | Alerta >= 63% | Crítico > 90%) ---
    if estados["ram"] == "critico":
        ram_pct = round(rng.uniform(90.4, 96.0 + 3.5 * sev), 1)
    elif estados["ram"] == "alerta":
        ram_pct = round(rng.uniform(64.0, 88.5), 1)
    else:
        base_ram = 32.0 * hora_fator
        if maquina["perfil"] in ("escada_degradacao", "critico_crescente"):
            base_ram += progresso_mes * 16.0
        ram_pct = round(min(56.0, max(18.0, rng.gauss(base_ram, 3.5))), 1)

    ram_uso = int(HW_SPEC["ram_total"] * (ram_pct / 100.0))

    # --- SWAP (Limite max = 90% | Alerta >= 63% | Crítico > 90%) ---
    if estados["swap"] == "critico" or (ram_pct > 93.0 and rng.random() < 0.60):
        swap_pct = round(rng.uniform(90.2, 95.5 + 4.0 * sev), 1)
    elif estados["swap"] == "alerta" or (ram_pct >= 74.0 and rng.random() < 0.45):
        swap_pct = round(rng.uniform(63.5, 88.5), 1)
    else:
        swap_pct = round(min(55.0, max(2.0, (ram_pct * 0.42) + rng.uniform(-3.0, 5.0))), 1)

    swap_uso = int(HW_SPEC["swap_total"] * (swap_pct / 100.0))

    # --- DISCO ---
    disco_pct = round(34.0 + (progresso_mes * 12.0) + rng.uniform(-0.1, 0.1), 1)
    disco_uso = int(HW_SPEC["disco_total"] * (disco_pct / 100.0))

    # --- PROCESSOS ---
    em_destaque = estados["cpu"] != "normal" or estados["ram"] != "normal"
    proc_cpu = rng.choice(PROCESSOS_PESADOS if em_destaque else PROCESSOS_NORMAIS)
    proc_ram = rng.choice(PROCESSOS_PESADOS if estados["ram"] != "normal" else PROCESSOS_NORMAIS)

    # --- REDE ---
    estado_rede_acumulado["bytes_env"] += rng.randint(150_000, 1_800_000)
    estado_rede_acumulado["bytes_rec"] += rng.randint(400_000, 4_500_000)
    estado_rede_acumulado["pac_env"] += rng.randint(200, 2_500)
    estado_rede_acumulado["pac_rec"] += rng.randint(350, 3_500)

    if estados["lat"] != "normal" or estados["down"] != "normal":
        estado_rede_acumulado["drop_out"] += rng.randint(1, 15)
        estado_rede_acumulado["drop_in"] += rng.randint(1, 20)

    download_bps = None
    upload_bps = None
    latencia_ms = None

    if incluir_speedtest:
        if estados["down"] == "critico":
            download_bps = round(rng.uniform(800_000, 4_400_000), 2)
        elif estados["down"] == "alerta":
            download_bps = round(rng.uniform(4_550_000, 6_380_000), 2)
        else:
            download_bps = round(rng.uniform(28_000_000, 95_000_000), 2)

        if estados["up"] == "critico":
            upload_bps = round(rng.uniform(500_000, 4_400_000), 2)
        elif estados["up"] == "alerta":
            upload_bps = round(rng.uniform(4_550_000, 6_380_000), 2)
        else:
            upload_bps = round(rng.uniform(14_000_000, 45_000_000), 2)

        if estados["lat"] == "critico":
            latencia_ms = round(rng.uniform(205.0, 450.0 + 400.0 * sev), 2)
        elif estados["lat"] == "alerta":
            latencia_ms = round(rng.uniform(142.0, 198.0), 2)
        else:
            latencia_ms = round(rng.uniform(12.0, 58.0), 2)

    captura = {
        "timestamp": dt.strftime("%Y-%m-%d %H:%M:%S"),
        "endereco_mac": maquina["mac"],
        "ip": maquina["ip"],
        "cpu_uso_pct": cpu_uso_media,
        "qtd_cpu_fisica": HW_SPEC["cpu_fisica"],
        "qtd_cpu_logica": HW_SPEC["cpu_logica"],
        "cpu_freq": cpu_freq,
        "cpu_freq_total": HW_SPEC["cpu_freq_max"],
        "load_avg_1m": load_base,
        "load_avg_5m": round(load_base * rng.uniform(0.9, 1.1), 2),
        "load_avg_15m": round(load_base * rng.uniform(0.85, 1.05), 2),
        "ram_uso": ram_uso,
        "ram_uso_pct": ram_pct,
        "ram_total": HW_SPEC["ram_total"],
        "swap_uso": swap_uso,
        "swap_uso_pct": swap_pct,
        "swap_total": HW_SPEC["swap_total"],
        "disco_uso": disco_uso,
        "disco_uso_pct": disco_pct,
        "disco_total": HW_SPEC["disco_total"],
        "qtd_processos": rng.randint(135, 210),
        "maior_processo_cpu": proc_cpu,
        "maior_processo_cpu_pct": round(min(98.0, cpu_uso_media * rng.uniform(0.45, 0.75)), 1),
        "maior_processo_ram": proc_ram,
        "maior_processo_ram_pct": round(min(85.0, ram_pct * rng.uniform(0.30, 0.55)), 1),
        "download_bps": download_bps,
        "upload_bps": upload_bps,
        "latencia_ms": latencia_ms,
        "bytes_enviados": estado_rede_acumulado["bytes_env"],
        "bytes_recebidos": estado_rede_acumulado["bytes_rec"],
        "pacotes_enviados": estado_rede_acumulado["pac_env"],
        "pacotes_recebidos": estado_rede_acumulado["pac_rec"],
        "pacotes_perdidos_saindo": estado_rede_acumulado["drop_out"],
        "pacotes_perdidos_chegando": estado_rede_acumulado["drop_in"],
    }

    for i in range(MAX_NUCLEOS):
        captura[f"cpu_{i + 1}"] = nucleos[i] if i < len(nucleos) else None

    return captura


def gerar_e_enviar_historico():
    if not BUCKET_NOME:
        raise SystemExit("Erro: BUCKET_NAME não definido no arquivo .env")

    s3 = boto3.client("s3")
    enviados_anteriores = carregar_checkpoint()

    agora = datetime.now().replace(minute=0, second=0, microsecond=0)
    inicio = agora - timedelta(days=DIAS_HISTORICO)
    total_segundos_periodo = (agora - inicio).total_seconds()

    total_ciclos_por_maquina = int(total_segundos_periodo // INTERVALO_ENTRE_CSVS_SEG)
    total_geral = total_ciclos_por_maquina * len(MAQUINAS)

    print(f"Iniciando geração de histórico (CSVs + Logs JSONL) para {len(MAQUINAS)} máquinas")
    print(f"Hardware configurado: {HW_SPEC['cpu_fisica']} físicos / {HW_SPEC['cpu_logica']} lógicos | RAM: {HW_SPEC['ram_total'] // 1024**3} GB")
    print(f"Bucket destino: s3://{BUCKET_NOME}")
    print(f"Período: {inicio} até {agora}")
    print(f"Total previsto: {total_geral} CSVs + {total_geral} arquivos de Log\n")

    contador_enviados = 0
    contador_pulados = 0

    for maquina in MAQUINAS:
        rng = random.Random(maquina["seed"])
        mac_limpo = maquina["mac"].replace(":", "")

        estado_rede = {
            "bytes_env": rng.randint(10_000_000, 50_000_000),
            "bytes_rec": rng.randint(20_000_000, 90_000_000),
            "pac_env": rng.randint(50_000, 200_000),
            "pac_rec": rng.randint(80_000, 300_000),
            "drop_out": 0,
            "drop_in": 0,
        }

        maquina_estado = {
            "ciclos_restantes": 0,
            "cooldown_restante": 0,
            "estados_ativos": estado_normal_padrao(),
        }

        print(f"--- Processando {maquina['apelido']} ({maquina['mac']}) | Perfil: {maquina['perfil']} ---")

        for ciclo_idx in range(total_ciclos_por_maquina):
            inicio_ciclo = inicio + timedelta(seconds=ciclo_idx * INTERVALO_ENTRE_CSVS_SEG)
            fim_ciclo = inicio_ciclo + timedelta(seconds=(CAPTURAS_POR_CICLO - 1) * INTERVALO_COLETA_SEG)
            progresso_mes = (inicio_ciclo - inicio).total_seconds() / total_segundos_periodo

            particao = f"ano={fim_ciclo:%Y}/mes={fim_ciclo:%m}/dia={fim_ciclo:%d}/hora={fim_ciclo:%H}"
            chave_csv = f"{PREFIXO_METRICAS}/{particao}/{mac_limpo}_{fim_ciclo:%H%M}_captura.csv"
            chave_log = f"{PREFIXO_LOGS}/{particao}/{mac_limpo}_{fim_ciclo:%H%M}_log.jsonl"

            estados = atualizar_maquina_incidentes(
                maquina_estado=maquina_estado,
                perfil=maquina["perfil"],
                progresso_mes=progresso_mes,
                dt=fim_ciclo,
                rng=rng,
            )

            if chave_csv in enviados_anteriores:
                contador_pulados += 1
                continue

            buffer_csv = io.StringIO()
            writer = None
            registros_log = []

            if ciclo_idx == 0:
                registros_log.append(
                    criar_registro_log(inicio_ciclo - timedelta(seconds=3), maquina["mac"], "INFO", "O embarcado está cadastrado. Prosseguindo...")
                )
                registros_log.append(
                    criar_registro_log(inicio_ciclo - timedelta(seconds=2), maquina["mac"], "INFO", "Iniciando coleta de métricas do embarcado...")
                )

            for passo in range(CAPTURAS_POR_CICLO):
                ts_captura = inicio_ciclo + timedelta(seconds=passo * INTERVALO_COLETA_SEG)
                eh_ultima = (passo == CAPTURAS_POR_CICLO - 1)

                linha = gerar_linha_captura(
                    maquina=maquina,
                    dt=ts_captura,
                    estado_rede_acumulado=estado_rede,
                    estados=estados,
                    incluir_speedtest=eh_ultima,
                    progresso_mes=progresso_mes,
                    rng=rng,
                )

                if writer is None:
                    writer = csv.DictWriter(
                        buffer_csv,
                        fieldnames=list(linha.keys()),
                        delimiter=";",
                        lineterminator="\n",
                    )
                    writer.writeheader()

                writer.writerow(linha)

                registros_log.append(
                    criar_registro_log(
                        ts_captura,
                        maquina["mac"],
                        "INFO",
                        f"Coleta realizada com sucesso ({passo + 1}/{CAPTURAS_POR_CICLO} no buffer)",
                    )
                )

            if (estados["down"] == "critico" or estados["lat"] == "critico") and rng.random() < 0.15:
                registros_log.append(
                    criar_registro_log(
                        fim_ciclo,
                        maquina["mac"],
                        "AVISO",
                        "Falha no speedtest: HTTP Error 503: Service Unavailable",
                    )
                )

            registros_log.append(
                criar_registro_log(
                    fim_ciclo + timedelta(seconds=1),
                    maquina["mac"],
                    "INFO",
                    f"Arquivo s3://{BUCKET_NOME}/{chave_csv} enviado com sucesso ({CAPTURAS_POR_CICLO} capturas)",
                )
            )

            try:
                s3.put_object(
                    Bucket=BUCKET_NOME,
                    Key=chave_csv,
                    Body=buffer_csv.getvalue().encode("utf-8"),
                    ContentType="text/csv",
                )

                s3.put_object(
                    Bucket=BUCKET_NOME,
                    Key=chave_log,
                    Body=("\n".join(registros_log) + "\n").encode("utf-8"),
                    ContentType="application/x-ndjson",
                )

                salvar_checkpoint(chave_csv)
                contador_enviados += 1

                if contador_enviados % 100 == 0:
                    total_atual = contador_enviados + contador_pulados
                    pct = (total_atual / total_geral) * 100
                    print(f"[{pct:5.1f}%] {total_atual}/{total_geral} ciclos enviados (CSVs + Logs) | Último: {chave_csv}")

                if DELAY_ENTRE_CICLOS > 0:
                    time.sleep(DELAY_ENTRE_CICLOS)

            except (BotoCoreError, ClientError) as e:
                print(f"[ERRO] Falha ao enviar ciclo {chave_csv}: {e}")
                print("Aguardando 5s antes de continuar...")
                time.sleep(5)

    print(f"\nConcluído! Ciclos enviados agora: {contador_enviados} | Já existentes (pulados): {contador_pulados}")


if __name__ == "__main__":
    gerar_e_enviar_historico()