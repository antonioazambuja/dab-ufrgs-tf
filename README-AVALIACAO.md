# Trabalho C — Processamento de fluxos na borda com KubeEdge + Apache Flink

**Disciplina:** DAB · **Grupo:** _Membro 1, Membro 2, Membro 3, Membro 4_ · **Repositório:** https://github.com/antonioazambuja/dab-ufrgs-tf

> Instalação, resumo e avaliação de um **sistema com recursos de DAB**: o **KubeEdge**, que estende o Kubernetes até dispositivos de borda (Raspberry Pi), usado para executar um job de **Apache Flink** na borda consumindo eventos de um **Apache Kafka** na nuvem (AWS). O passo a passo completo de implantação está no [README.md](README.md); este documento traz a apresentação, a análise da instalação e a avaliação.

---

## 1. Apresentação do software

### 1.1 O problema

Aplicações de dados em fluxo (IoT, sensores, telemetria) geram eventos longe do data center. Enviar tudo para a nuvem custa banda e latência, e falha quando a conexão cai. A alternativa é **processar perto da fonte (borda)** e mandar para a nuvem só o que interessa, mantendo **uma única forma de gerenciar** as aplicações nos dois lados.

### 1.2 Componentes avaliados

| Software | Versão | Papel no trabalho |
|---|---|---|
| **KubeEdge** (projeto CNCF) | v1.23.1 | Estende o Kubernetes para a borda: o nó de borda aparece como um nó comum no cluster |
| **EdgeMesh** | chart `main` | Descoberta de serviços e DNS entre nuvem e borda (substitui kube-proxy/CNI na borda) |
| **Apache Flink** | 1.19.1 (Java 11) | Motor de processamento de fluxos com estado; roda **na borda** |
| **Apache Kafka** (Strimzi) | Kafka 4.4.0 (KRaft) · operador 1.4.0 | Log distribuído de eventos; roda **na nuvem** |
| **k6 + xk6-kafka** | latest | Gerador de carga (produtor Kafka) |
| Kubernetes (kOps) | 1.32 | Plano de controle na AWS |

### 1.3 Arquitetura do KubeEdge

```
         NUVEM (Kubernetes)                                   BORDA (Raspberry Pi)
 ┌────────────────────────────────┐   WebSocket/QUIC   ┌─────────────────────────────────┐
 │ kube-apiserver                 │   :10000 (TLS)     │ EdgeCore                        │
 │      ▲                         │◄──────────────────►│  ├─ EdgeHub   (conexão c/ nuvem)│
 │ CloudCore                      │                    │  ├─ MetaManager (SQLite local)  │
 │  ├─ CloudHub                   │                    │  ├─ Edged   (kubelet "leve")    │
 │  ├─ EdgeController             │                    │  ├─ MetaServer (API local)      │
 │  ├─ DynamicController          │                    │  ├─ EventBus / DeviceTwin (MQTT)│
 │  └─ SyncController             │                    │  └─ containerd                  │
 └────────────────────────────────┘                    └─────────────────────────────────┘
```

Pontos centrais para DAB:

- **Autonomia da borda:** o MetaManager guarda os metadados (pods, configmaps, secrets) em **SQLite local**. Se a conexão com a nuvem cair, os pods continuam rodando e são reiniciados localmente.
- **Comunicação invertida:** a borda abre a conexão com a nuvem (WebSocket ou QUIC). A borda não precisa de IP público e funciona atrás de NAT.
- **Edged** é uma versão enxuta do kubelet, pensada para hardware com pouca memória (ARM).
- **Mesma API:** Deployments, Services e ConfigMaps comuns, selecionados para a borda pelo rótulo `node-role.kubernetes.io/edge`.

### 1.4 A aplicação usada na avaliação

```
k6 (borda) ──► Kafka my-topic (nuvem) ──EdgeMesh──► Flink KafkaFilterJob (borda) ──► stdout
```

`KafkaFilterJob` (`src/main/java/com/example/KafkaFilterJob.java`) lê `my-topic` e **descarta** mensagens vazias e eventos `"Hey World!"`. O k6 produz, a cada iteração, uma mensagem `"Hello World!"` e uma `"Hey World!"`. Por isso o resultado esperado é **exatamente 50 % das mensagens** sendo impressas, o que serve de teste funcional.

---

## 2. Aspectos da instalação

### 2.1 Como foi instalado

| Etapa | Ferramenta | Comando (Makefile) |
|---|---|---|
| Cluster Kubernetes na AWS (3 control planes + 3 workers, sub-redes privadas) | kOps | `make kops-create-cluster` |
| Rede nuvem ⇄ casa (rotas de sub-rede) | Tailscale | `make tailscale-vpc-attach` + passos manuais |
| CloudCore | `keadm init` | `make kube-edge-cloud-setup` |
| EdgeMesh (workers como relays) | Helm | `make install-edge-mesh` |
| Kafka | Strimzi (Helm) | `make install-kafka` |
| EdgeCore no Raspberry Pi | `keadm join` | manual (ver README, passo 6) |
| Ajuste do edgecore (metaServer + DNS do EdgeMesh) | awk via SSH | `make edgecore-config` |
| Job Flink (imagem arm64) | Maven + Docker buildx | `make install-flink` |

### 2.2 Onde roda

| Lado | Hardware | SO | Observação |
|---|---|---|---|
| Nuvem | AWS us-east-1: 3× m5.large + 3× t3.xlarge | Ubuntu 24.04 amd64 | sem IP público (sub-redes privadas) |
| Borda | Raspberry Pi _(modelo/RAM: preencher)_ | _(SO: preencher)_ arm64 | containerd, atrás do NAT de casa |

### 2.3 Portabilidade

- **Arquiteturas:** EdgeCore e keadm têm binários amd64, arm64 e arm. O job Flink precisou de uma imagem `linux/arm64` (`docker buildx --platform linux/arm64`). Para uma borda x86, basta gerar a imagem amd64.
- **Lado nuvem:** qualquer Kubernetes compatível serve (kOps, EKS, k3s, kind…). O kOps foi usado por permitir controle total dos nós.
- **Runtime:** containerd (padrão) ou outro runtime CRI, informado com `--remote-runtime-endpoint`.
- **Rede:** a borda só precisa alcançar o CloudCore nas portas 10000–10004. Usamos Tailscale porque os nós da nuvem estão em sub-redes privadas.

### 2.4 Dificuldades encontradas

| Problema | Causa | Solução |
|---|---|---|
| `keadm join` com timeout | borda tentava IP público; nós estão em sub-rede privada / SG fechado | join pelo IP privado via Tailscale e liberação das portas 10000–10004 |
| Calico e kube-proxy tentando subir na borda | DaemonSets agendam em todos os nós | patch de afinidade (`node-role.kubernetes.io/edge DoesNotExist`) |
| Pods da borda sem DNS de cluster | edgecore sem metaServer e sem clusterDNS | `make edgecore-config` (169.254.96.16 / cluster.local) |
| Kafka inalcançável da borda | broker anunciava endereço interno do pod | listener com `advertisedHost` em um Service resolvido pelo EdgeMesh |
| Imagem Flink não executava no Pi | imagem amd64 | build multi-arquitetura com buildx |
| _(adicionar outras)_ | | |

---

## 3. Como usar no II

O KubeEdge não está instalado no II (_confirmar com o suporte_). Há duas formas de reproduzir o trabalho:

**Opção A: igual ao trabalho (AWS + Raspberry Pi).** Requer conta AWS (custo por hora dos 6 nós). Siga o [README.md](README.md) e use `make start-lab`. Para reduzir custo, use 1 control plane e 1 worker.

**Opção B: local, sem custo (laboratório do II).**

1. Em uma máquina Linux do laboratório, suba um Kubernetes leve (ex.: k3s) como "nuvem".
2. Use uma segunda máquina, VM ou Raspberry Pi **na mesma rede** como borda. Nesse caso o Tailscale não é necessário.
3. Na "nuvem": `keadm init --advertise-address=<IP da máquina> --kubeedge-version=v1.23.1`.
4. Na borda: `keadm join --cloudcore-ipport=<IP>:10000 --token=$(keadm gettoken)`.
5. Instale EdgeMesh, Kafka e Flink com os alvos `install-edge-mesh`, `install-kafka` e `install-flink`. Em `install-edge-mesh`, troque a descoberta via AWS pelo IP da máquina-nuvem. Se a borda for x86, gere a imagem Flink para `linux/amd64`.

Requisitos mínimos sugeridos para a borda: 2 GB de RAM (o Flink usa ~800 MB no JobManager e ~1 GB no TaskManager, conforme `flink/standalone.yaml`), cgroups de memória habilitados e acesso de saída às portas 10000–10004 do CloudCore.

---

## 4. Avaliação

Todos os testes usam pequenos programas e scripts deste repositório. **Os valores das tabelas devem ser preenchidos com as medições do grupo** (média de pelo menos 3 execuções, com desvio padrão).

### 4.1 Ambiente de medição

Registre: modelo e RAM do Pi, SO e kernel (`uname -a`), versões (`keadm version`, `kubectl version`) e a latência da rede borda→nuvem:

```bash
# no Pi: RTT até um nó da nuvem através do Tailscale
ping -c 20 <IP_PRIVADO_NO_NUVEM> | tail -1
```

### 4.2 T1 — Tempo de instalação e de implantação (tempo)

```bash
# no Pi: tempo para entrar no cluster
time sudo keadm join --cloudcore-ipport=<IP>:10000 --token=<TOKEN> \
  --kubeedge-version=v1.23.1 --remote-runtime-endpoint=unix:///run/containerd/containerd.sock

# na estação: tempo até o Flink ficar pronto na borda
kubectl -n flink delete deploy --all
time (kubectl apply -f flink/standalone.yaml && \
      kubectl -n flink wait pod -l app=flink --for=condition=Ready --timeout=15m)
```

Meça o deploy **frio** (sem a imagem no Pi: `sudo crictl rmi docker.io/ablackout3/kafka-filter-job:1.0.5`) e **quente** (imagem em cache).

| Medida | Execução 1 | 2 | 3 | Média ± dp |
|---|---|---|---|---|
| `keadm join` (s) | | | | |
| Deploy Flink frio (s) | | | | |
| Deploy Flink quente (s) | | | | |

### 4.3 T2 — Consumo de memória e CPU na borda (memória)

Script de coleta, rodando no Pi durante os testes (grava um CSV a cada 5 s):

```bash
#!/usr/bin/env bash
# bench/coleta-recursos.sh — uso: ./coleta-recursos.sh saida.csv
OUT=${1:-recursos.csv}
echo "ts,edgecore_rss_kb,edgecore_cpu,containerd_rss_kb,java_rss_kb,java_cpu,mem_livre_kb" > "$OUT"
while true; do
  e=$(ps -C edgecore  -o rss=,pcpu= | awk '{r+=$1;c+=$2} END{print r+0","c+0}')
  c=$(ps -C containerd -o rss=      | awk '{r+=$1} END{print r+0}')
  j=$(ps -C java      -o rss=,pcpu= | awk '{r+=$1;c+=$2} END{print r+0","c+0}')
  f=$(awk '/MemAvailable/{print $2}' /proc/meminfo)
  echo "$(date +%s),$e,$c,$j,$f" >> "$OUT"
  sleep 5
done
```

Cenários: (a) Pi ocioso, só EdgeCore; (b) Flink rodando sem carga; (c) Flink com o k6 ativo (seção 4.4).

| Cenário | EdgeCore RSS (MB) | EdgeCore CPU (%) | Java/Flink RSS (MB) | Java CPU (%) | Memória livre (MB) |
|---|---|---|---|---|---|
| (a) ocioso | | | — | — | |
| (b) Flink sem carga | | | | | |
| (c) Flink + k6 | | | | | |

Para comparar com o kubelet completo, rode `ps -C kubelet -o rss=` em um worker da nuvem.

### 4.4 T3 — Vazão e correção do filtro (desempenho + funcionalidade)

1. Inicie a coleta de recursos no Pi (4.3).
2. Inicie a carga: `make run-producer` (5 VUs, 10 min).
3. No fim do teste, conte as mensagens produzidas (resumo do k6) e as processadas pelo Flink:

```bash
# resumo do k6 (contadores do writer: mensagens e erros)
kubectl logs -l k6_cr=kafka-producer-load --tail=60

# total de mensagens no tópico (offset final)
kubectl -n kafka exec my-cluster-dual-role-0 -- \
  /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic my-topic

# atraso (lag) do consumidor Flink; offsets são confirmados a cada checkpoint (30 s)
kubectl -n kafka exec my-cluster-dual-role-0 -- \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group flink-consumer-group

# mensagens que passaram no filtro (no Pi)
sudo crictl logs $(sudo crictl ps --name taskmanager -q) 2>&1 | grep -c "Hello World"
```

| Medida | Valor |
|---|---|
| Mensagens produzidas (k6) | |
| Vazão de produção (msg/s) = produzidas / 600 s | |
| Mensagens impressas pelo Flink | |
| Razão impressas / produzidas (**esperado: 0,50**) | |
| Lag máximo do consumidor durante o teste | |
| Erros de escrita no k6 | |

Variação sugerida para uma avaliação mais completa: repita com 1, 5, 10 e 20 VUs (`vus` em `flink/load-test/load-test.js`) e faça um gráfico de vazão × VUs e de memória do Flink × VUs, até o ponto em que o lag passa a crescer sem parar (saturação do Pi ou da rede).

### 4.5 T4 — Autonomia da borda com a nuvem desconectada (funcionalidade)

Este teste demonstra o principal diferencial do KubeEdge.

```bash
# no Pi: cortar a conexão com a nuvem
sudo tailscale down
date +%s > /tmp/t_corte

# 1) os containers continuam rodando?
sudo crictl ps | grep -E "jobmanager|taskmanager"

# 2) recuperação local: matar o TaskManager e ver o edgecore recriá-lo sem a nuvem
sudo crictl stop $(sudo crictl ps --name taskmanager -q)
sleep 30; sudo crictl ps --name taskmanager

# na estação: o nó aparece NotReady após o timeout, mas os pods não são removidos da borda
kubectl get nodes -l node-role.kubernetes.io/edge -w

# reconectar e medir o tempo até o nó voltar a Ready
sudo tailscale up --accept-routes
```

| Verificação | Resultado |
|---|---|
| Pods continuam rodando sem a nuvem? | sim / não |
| TaskManager recriado localmente sem a nuvem? | sim / não (tempo: s) |
| Tempo até o nó voltar a `Ready` após reconectar (s) | |
| Flink retoma o consumo do Kafka após reconectar? (lag volta a zero) | sim / não |

> Sem conexão com a nuvem, o Flink também perde acesso ao Kafka. O teste mostra que a **aplicação sobrevive** e retoma do último checkpoint/offset, não que ela continua processando sem dados.

### 4.6 T5 — Serviços nuvem ⇄ borda com EdgeMesh (funcionalidade)

```bash
kubectl apply -f busybox/
kubectl exec ds/busybox-edge  -- nslookup my-cluster-kafka-0-edgemesh.kafka.svc.cluster.local
kubectl exec ds/busybox-edge  -- nslookup cloud-test-svc.default.svc.cluster.local
kubectl exec ds/busybox-cloud -- nslookup edge-test-svc.default.svc.cluster.local
```

| Origem → destino | Resolve? | Conecta? |
|---|---|---|
| borda → Kafka (nuvem) | | |
| borda → serviço da nuvem | | |
| nuvem → serviço da borda | | |

### 4.7 Análise (preencher após as medições)

Pontos a discutir com base nos números:

- **Custo da borda:** memória do EdgeCore comparada à do kubelet e quanto sobra no Pi para a aplicação. O Flink (JVM) é o maior consumidor; vale ou não a pena rodá-lo na borda?
- **Vazão:** limite do Pi, e se o gargalo é CPU, memória ou o enlace Tailscale (RTT medido em 4.1).
- **Funcionalidade:** o filtro está correto (razão 0,50)? Há perda ou duplicação após a reconexão (semântica do checkpoint/offset)?
- **Autonomia:** o que o KubeEdge garante (pods e metadados locais) e o que ele não garante (acesso a serviços da nuvem).
- **Complexidade de instalação:** número de componentes e problemas de rede, comparado a usar só Kubernetes ou só um broker local na borda.

### 4.8 Conclusão

_(Texto do grupo: quando usar KubeEdge + Flink na borda, limitações observadas e trabalhos futuros, como sink do Flink de volta para o Kafka, medição de latência ponta a ponta com timestamps, vários Pis e QUIC em vez de WebSocket.)_

---

## 5. Demonstração

Roteiro sugerido (~15 min), com **todos os membros** participando:

| # | Parte | Responsável | O que mostrar |
|---|---|---|---|
| 1 | Apresentação e arquitetura (seções 1.2–1.4) | Membro 1 | diagrama, papel de cada componente |
| 2 | Cluster e nó de borda | Membro 2 | `kubectl get nodes -o wide` (nó edge arm64), pods no namespace `kubeedge` |
| 3 | Pipeline ao vivo | Membro 3 | `make run-producer` + logs do Flink filtrando `"Hey World!"`, kafka-ui |
| 4 | Teste de autonomia (4.5) | Membro 4 | `tailscale down`, pods seguem rodando, reconexão |
| 5 | Resultados e conclusão (4.2–4.8) | todos | tabelas/gráficos |

Checklist antes da apresentação: cluster no ar, token válido (`keadm gettoken` dura 24 h), Pi ligado e conectado ao Tailscale, imagem Flink em cache no Pi e `kubectl` configurado em mais de uma máquina.

### Perguntas para estudo (respostas individuais)

1. Qual a diferença entre CloudCore e EdgeCore, e por que é a borda que abre a conexão?
2. O que acontece com os pods da borda quando a conexão com a nuvem cai? Onde ficam os metadados?
3. Por que Calico e kube-proxy não rodam na borda, e o que os substitui?
4. Para que servem o `metaServer` e o `clusterDNS: 169.254.96.16` no `edgecore.yaml`?
5. Por que o broker Kafka anuncia `my-cluster-kafka-0-edgemesh` em vez do endereço do pod?
6. Como o Flink garante que não perde mensagens após uma falha (checkpoints + offsets)? Qual o intervalo usado?
7. Por que o JobManager e o TaskManager usam `hostNetwork` e precisam estar no mesmo Pi?
8. Por que foi preciso gerar a imagem para `linux/arm64`?
9. Qual foi o gargalo de vazão observado e como os dados mostram isso?
10. Em que cenário não vale a pena processar na borda?

---

## Referências

- KubeEdge — documentação: https://kubeedge.io/docs/
- EdgeMesh — documentação: https://edgemesh.netlify.app/
- Apache Flink 1.19 — documentação: https://nightlies.apache.org/flink/flink-docs-release-1.19/
- Strimzi — documentação: https://strimzi.io/documentation/
- k6 / xk6-kafka: https://github.com/mostafa/xk6-kafka
- kOps: https://kops.sigs.k8s.io/