# 🛰️ GEWOM — Global Early Warning OSINT Monitor

<p align="center">
  <img src="https://readme-typing-svg.demolab.com?font=Fira+Code&weight=600&size=28&duration=3000&pause=500&color=2CF5A6&center=true&vCenter=true&width=700&lines=GEWOM+%7C+Global+Early+Warning;OSINT+%7C+Conflict+Monitoring;AIS+%7C+Seismic+%7C+Telegram+%7C+RSS;Ukraine+%7C+Israel+%7C+Middle+East;Credibility+as+a+shield" alt="GEWOM" />
</p>

![TheCondor](GEWOM.jpg)

![Version](https://img.shields.io/badge/version-2.6-blue)
![Python](https://img.shields.io/badge/python-3.9%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)
![Status](https://img.shields.io/badge/status-active-success)

[![bug](https://img.shields.io/badge/bug-d73a4a?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3Abug)
[![enhancement](https://img.shields.io/badge/enhancement-a2eeef?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3Aenhancement)
[![documentation](https://img.shields.io/badge/documentation-0075ca?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3Adocumentation)
[![security](https://img.shields.io/badge/security-b60205?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3Asecurity)
[![accessibility](https://img.shields.io/badge/accessibility-0075ca?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3Aaccessibility)
[![source](https://img.shields.io/badge/source-c5def5?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3Asource)
[![telegram](https://img.shields.io/badge/telegram-2CA5E0?style=flat-square&logo=telegram)](https://github.com/Condor2026/GEWOM/issues?q=label%3Atelegram)
[![translation](https://img.shields.io/badge/translation-5319e7?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3Atranslation)
[![detection](https://img.shields.io/badge/detection-fbca04?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3Adetection)
[![performance](https://img.shields.io/badge/performance-1d76db?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3Aperformance)
[![question](https://img.shields.io/badge/question-d876e3?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3Aquestion)
[![help wanted](https://img.shields.io/badge/help%20wanted-008672?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3A%22help+wanted%22)
[![good first issue](https://img.shields.io/badge/good%20first%20issue-7057ff?style=flat-square&logo=github)](https://github.com/Condor2026/GEWOM/issues?q=label%3A%22good+first+issue%22)

![Type](https://img.shields.io/badge/type-OSINT-2CF5A6?style=for-the-badge)
![Purpose](https://img.shields.io/badge/purpose-early%20warning-ff2d55?style=for-the-badge)
![Domain](https://img.shields.io/badge/domain-conflict%20monitoring-ff9500?style=for-the-badge)
![Mode](https://img.shields.io/badge/mode-real--time-5ee7ff?style=for-the-badge)
![Sources](https://img.shields.io/badge/sources-20%2B-c77dff?style=for-the-badge)
![API Keys](https://img.shields.io/badge/API%20keys-optional-2CF5A6?style=for-the-badge)
![Self-hosted](https://img.shields.io/badge/self--hosted-127.0.0.1%3A5000-5ee7ff?style=for-the-badge)
![Languages](https://img.shields.io/badge/languages-RU%20%7C%20UK%20%7C%20EN%20%7C%20HE%20%7C%20ES-ffd60a?style=for-the-badge)
![Seismic](https://img.shields.io/badge/seismic-USGS%20%7C%20EMSC%20%7C%20GEOFON-8B4513?style=for-the-badge)
![Telegram](https://img.shields.io/badge/telegram-15%2B%20channels-2CA5E0?style=for-the-badge&logo=telegram)

![Israel](https://img.shields.io/badge/Israel-Tzeva%20Adom%20%7C%20Oref-005EB8?style=flat-square)
![Ukraine](https://img.shields.io/badge/Ukraine-alerts.com.ua%20%7C%20Kyiv%20Digital-FFD700?style=flat-square)
![Seismic](https://img.shields.io/badge/seismic-USGS%20%7C%20EMSC%20%7C%20GEOFON-8B4513?style=flat-square)
![NASA](https://img.shields.io/badge/NASA-FIRMS%20%7C%20EONET-0B3D91?style=flat-square&logo=nasa)
![GDELT](https://img.shields.io/badge/GDELT-GEO%20%7C%20Cloud-2CF5A6?style=flat-square)
![Telegram](https://img.shields.io/badge/Telegram-15%2B%20channels-2CA5E0?style=flat-square&logo=telegram)
![RSS](https://img.shields.io/badge/RSS-war%20%7C%20OSINT%20%7C%20official-FFA500?style=flat-square&logo=rss)
![NATO](https://img.shields.io/badge/NATO-%7C%20UN%20%7C%20IAEA%20%7C%20FCDO%20%7C%20Kremlin-0072CE?style=flat-square)
![Credibility](https://img.shields.io/badge/credibility-A%2FB%2FC%2FD-critical-ff2d55?style=flat-square)

Monitor **OSINT** de alerta temprana global: agrega alertas de misiles, drones, ataques, sismos/explosiones catalogadas, comunicados oficiales, prensa de guerra, medios estatales y canales de Telegram desde **más de 20 fuentes públicas**. Funciona **sin claves API**; las claves solo añaden fuentes extra.

Servidor local en `http://127.0.0.1:5000` con dashboard web, API JSON, historial SQLite, exportación CSV/JSON y pestañas de errores/Telegram/búsqueda.

> ⚠️ **Lee el [DISCLAIMER](DISCLAIMER.md) antes de usar.** Esta herramienta **agrega fuentes públicas**; **no es un sistema oficial de alerta temprana** y **no sustituye** a las autoridades.

---

## 🧭 ¿Qué es GEWOM y para qué sirve?

![Condor](Analytic.png)
GEWOM es un **agregador OSINT de alerta temprana** pensado para **investigadores, periodistas, analistas y ciudadanos informados** que quieren ver en un solo panel lo que está pasando en zonas de conflicto activo (Ucrania, Israel/Medio Oriente, etc.) leyendo **fuentes públicas**:

- 🚨 **Alertas en tiempo real** de defensa civil: Israel (Tzeva Adom, Oref) y Ucrania (alerts.com.ua, Ubilling, alerts.in.ua, Kyiv Digital, Neptun).
- 🌍 **Sensores sísmicos** (USGS, EMSC, GEOFON) con **heurística de candidatos a explosión**: sismos superficiales, pequeños y dentro de zonas de conflicto.
- 🔥 **NASA FIRMS** (focos térmicos), **NASA EONET** (volcanes, incendios, tormentas severas), **GDELT GEO** (menciones geolocalizadas de ataques), **GDELT Cloud** y **World Monitor** (opcionales con clave).
- 📰 **Prensa de guerra y OSINT verificable**: ISW, Bellingcat, Oryx, Kyiv Independent, Meduza, Moscow Times, Critical Threats, TWZ, Defense One, ONU Noticias, Long War Journal, Naval News, Kyiv Post, Al-Monitor, Atlantic Council.
- 🏛️ **Comunicados oficiales**: Dept. Estado USA, FCDO UK, MoD UK, Kremlin, OTAN, IAEA, ONU, CENTCOM, Pentágono, Casa Blanca y UE. Detecta automáticamente **movilización, ley marcial, cierre de espacio aéreo, ultimátums, declaraciones nucleares, evacuaciones, avisos de viaje nivel 3/4 y Artículo 4/5 de la OTAN**.
- 📡 **Telegram público**: 15+ canales preconfigurados y **buscador nativo opcional** vía Telethon.
- 🧠 **Credibilidad A/B/C/D** para cada fuente: oficial / prensa-OSINT / parte implicada / no verificado.
- 🔗 **Correlación** entre sismos candidatos a explosión y alertas/reportes de ataque a ≤150 km y ±30 min.
- 💾 **Historial en SQLite** con deduplicación, migración automática y exportación CSV/JSON.
- 🌐 **Traducción automática opcional**: Google gtx + MyMemory públicos; DeepL / LibreTranslate si tienes clave.
- ⚡ **Cache TTL 15s** y ejecución paralela de fuentes.
- 🔌 **Auto-puerto**: si el 5000 está ocupado, busca el siguiente libre.

---

## 🎯 ¿A qué tipo de usuario sirve?

![Condor](Correlacions.png)

| Perfil | Uso típico |
|--------|------------|
| **Investigador OSINT** | Contrastar partes de guerra con fuentes independientes y credibilidad asignada. |
| **Periodista** | Detectar eventos geolocalizados antes de escribir; exportar historial a CSV. |
| **Analista de riesgo** | Ver si hay explosiones catalogadas por redes sísmicas en zona de conflicto. |
| **Ciudadano informado** | Ver alertas aéreas y comunicados oficiales sin depender de un solo medio. |
| **Desarrollador** | Consumir la API JSON (`/api/alerts`, `/api/history`, `/api/export`) desde otro panel. |

> **GEWOM no adivina el futuro**: agrega lo que ya se publicó, lo clasifica por credibilidad y lo presenta. La interpretación y el contraste son tu responsabilidad.

---

## 🖥️ ¿Cómo se usa GEWOM? (guía paso a paso)

Esta sección explica **qué hacer desde cero** para tener el panel funcionando y qué mirar en cada pestaña.

### 1️⃣ Instalación (5 minutos)

```bash
# 1. Clona el repo
git clone https://github.com/Condor2026/GEWOM
cd GEWOM

# 2. Crea un entorno virtual e instala dependencias
python3 -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt

# 3. (Opcional) Copia el .env de ejemplo y edítalo con tus claves
cp .env.example .env
nano .env
```

Si no tienes `requirements.txt` a mano:

```bash
pip install flask requests beautifulsoup4 urllib3
```

Dependencia opcional para la búsqueda nativa de Telegram:

```bash
pip install telethon
```

### 2️⃣ Arrancar el servidor

```bash
python GEWOM.py
```

Verás en consola algo como:

```text
[HH:MM:SS] [INFO] GEWOM 2.6 arrancando en http://127.0.0.1:5000
[HH:MM:SS] [INFO] [Tzeva Adom] 0
[HH:MM:SS] [INFO] [USGS] 12
[HH:MM:SS] [INFO] [GDELT GEO] 8
...
```

Abre el navegador en 👉 **http://127.0.0.1:5000**

- Si el puerto 5000 está ocupado, GEWOM busca el siguiente libre automáticamente (5001, 5002…) y lo imprime en consola.
- Para verlo desde otro dispositivo de tu red: `MONITOR_HOST=0.0.0.0 python GEWOM.py` y entra por `http://IP-DE-TU-PC:5000`.

### 3️⃣ Qué ves en el dashboard web

Al abrir el panel tienes varias pestañas:

| Pestaña | Qué muestra | Para qué sirve |
|---------|-------------|----------------|
| **ALERTAS** | Lista de alertas activas ordenadas por severidad y hora, con mapa, filtros por tipo/fuente/creadibilidad y buscador. | Ver de un vistazo qué está pasando ahora mismo. |
| **MAPA** | Mapa mundial con marcadores (rojo = critical, naranja = high, amarillo = medium, gris = low). | Ubicar geográficamente los eventos. |
| **HISTORIAL** | Tabla desde SQLite con filtros por horas, fuente y texto. Botones de exportar CSV/JSON. | Consultar qué pasó en las últimas 6/24/72 h. |
| **ERRORES** | Estado de cada fuente: `ok`, `warn`, `skipped`, `error`, con contador y mensaje. | Ver qué fuente está caída y por qué (útil para depurar). |
| **TELEGRAM** | Lista de canales activos (built-in + custom). Puedes añadir un canal por `@usuario` o borrarlo. | Ampliar la monitorización a tus propios canales. |
| **BUSCAR** | Buscador de canales/grupos públicos de Telegram (DuckDuckGo + Bing + Telethon opcional) y vista previa de mensajes. | Encontrar canales nuevos sin salir del panel. |

### 4️⃣ Flujo típico de uso

[Condor](Graficos.png)

1. **Abres el panel** → miras la pestaña **ALERTAS**.
2. **Filtra por severidad** (`critical` primero) y por **creadibilidad A/B** si quieres solo fuentes sólidas.
3. **Si ves algo raro** (explosión candidata, comunicado nuclear, movilización), **cruzas con la prensa** de la misma zona y hora.
4. **Revisas la pestaña ERRORES** si una fuente concreta no devuelve nada (a veces las APIs públicas bloquean por IP).
5. **Si quieres seguir un canal**, ve a **TELEGRAM → BUSCAR**, pega `@canal`, previsualiza y pulsa **Añadir**.
6. **Si quieres guardar lo de hoy**, ve a **HISTORIAL** y pulsa **Exportar CSV**.

![Condor](Grafo.png)

### 5️⃣ Configuración opcional (solo si la necesitas)

GEWOM arranca sin `.env`. Copia `.env.example` a `.env` solo si quieres añadir claves o ajustar cosas:

| Variable | Para qué sirve |
|----------|----------------|
| `MONITOR_HOST` / `MONITOR_PORT` | Cambiar host/puerto (por defecto `127.0.0.1:5000`). |
| `NASA_FIRMS_KEY` | Focos térmicos de NASA (gratis en https://firms.modaps.eosdis.nasa.gov/api/area/). |
| `GDELT_API_KEY` | GDELT Cloud (opcional). |
| `WORLD_MONITOR_KEY` | World Monitor / ACLED (opcional). |
| `ALERTS_UA_TOKEN` | alerts.in.ua (gratis en https://alerts.in.ua/api-request). |
| `TG_API_ID` / `TG_API_HASH` | Telethon para búsqueda nativa de Telegram (https://my.telegram.org). |
| `DEEPL_API_KEY` / `LIBRETRANSLATE_*` | Traducción mejor (sin claves usa Google gtx + MyMemory). |
| `NTFY_URL` / `NOTIFY_WEBHOOK_URL` | Avisos push a móvil (ntfy) o webhook (Discord/Slack). |
| `EXTRA_RSS_FEEDS` / `EXTRA_WAR_FEEDS` / `EXTRA_STATEMENT_FEEDS` / `EXTRA_STATE_FEEDS` | Añadir tus propios feeds. |

### 6️⃣ Comandos útiles

```bash
# Arrancar normal
python GEWOM.py

# Arrancar en otro puerto
MONITOR_PORT=8080 python GEWOM.py

# Exponerlo a tu red local
MONITOR_HOST=0.0.0.0 python GEWOM.py

# Login único de Telethon (solo la primera vez, si quieres búsqueda nativa de Telegram)
python GEWOM.py --tg-login
```

### 7️⃣ Uso rápido de la API (para integrar en otro panel)

```bash
# Alertas actuales
curl "http://127.0.0.1:5000/api/alerts?force=1" | jq '.[0]'

# Historial de las últimas 6 horas
curl "http://127.0.0.1:5000/api/history?hours=6" | jq 'length'

# Exportar historial a CSV
curl -o alerts.csv "http://127.0.0.1:5000/api/export?format=csv"

# Añadir un canal de Telegram
curl -X POST "http://127.0.0.1:5000/api/telegram/channels" \
     -H "Content-Type: application/json" \
     -d '{"username":"bellingcat","name":"Bellingcat","lang":"en","keywords_only":false}'
```

---

## ✨ Características (v2.6)

- 🚨 **Alertas en tiempo real** de Israel (Tzeva Adom, Oref) y Ucrania (alerts.com.ua, Ubilling, alerts.in.ua, Kyiv Digital, Neptun).
- 🌍 **Sensores sísmicos** (USGS + EMSC + GEOFON) con **heurística de candidatos a explosión** y **detección de pruebas nucleares** en sitios conocidos (Punggye-ri, Novaya Zemlya, Lop Nur).
- 🔥 **NASA FIRMS**, **NASA EONET**, **GDELT GEO**, **GDELT Cloud**, **World Monitor**.
- 📰 **Prensa de guerra y OSINT verificable**: ISW, Bellingcat, Oryx, Kyiv Independent, Meduza, Moscow Times, Critical Threats, TWZ, Defense One, ONU Noticias, Long War Journal, Naval News, Kyiv Post, Al-Monitor, Atlantic Council.
- 🏛️ **Comunicados oficiales** con **clasificador multilingüe** (EN/ES/RU/UK) de crisis: guerra, nuclear, ley marcial, movilización, OTAN Art. 4/5, embajadas, espacio aéreo, ultimátum, evacuación, sanciones, despliegue, diplomacia.
- 📡 **Telegram** (canales públicos) con **buscador nativo opcional** (Telethon) + búsqueda web (DuckDuckGo + Bing).
- 🧠 **Credibilidad A/B/C/D** visible en cada alerta y en `/api/alerts`.
- 🔗 **Correlación sísmica** con alertas de ataque (≤150 km, ±30 min) → marca la alerta como `correlado`.
- 💾 **Historial en SQLite** con deduplicación por `fingerprint`, migración automática de v2.1 y exportación CSV/JSON.
- 🌐 **Traducción automática opcional** (Google gtx + MyMemory, DeepL / LibreTranslate).
- ⚡ **Cache TTL 15s**, ejecución paralela de fuentes y `Retry` para 429/5xx.
- 🔌 **Auto-puerto**: si `MONITOR_PORT` está ocupado, prueba el siguiente libre.
- 📝 **Auto-genera `.env.example`** junto al script al primer arranque.

---

## 📚 Fuentes integradas

| Categoría | Fuentes | Credibilidad |
|-----------|---------|--------------|
| **Israel** | Tzeva Adom, Oref (oficial) | A |
| **Ucrania** | alerts.com.ua, Ubilling, alerts.in.ua, Kyiv Digital, Neptun | A (Neptun: D) |
| **Satélite / global** | NASA FIRMS, NASA EONET, GDELT GEO, GDELT Cloud, World Monitor | A / B |
| **Sísmico** | USGS, EMSC, GEOFON | A |
| **Prensa / OSINT** | ISW, Bellingcat, Oryx, Kyiv Independent, Meduza, Moscow Times, Critical Threats, TWZ, Defense One, ONU Noticias, Long War Journal, Naval News, Kyiv Post, Al-Monitor, Atlantic Council | B |
| **Comunicados oficiales** | Dept. Estado USA, FCDO UK, MoD UK, Kremlin, OTAN, IAEA, ONU, CENTCOM, Pentágono, Casa Blanca, UE | A / C |
| **Medios estatales** | TASS, RT, Sputnik, IRNA, Tasnim, Press TV, Xinhua, CGTN, WAFA, SANA, Anadolu, Ukrinform | C |
| **Telegram** | Rybar, Readovka, WarGonzo, DeepState, UA Air Force, Повітряна тривога, Оперативний ЗСУ, Минобороны РФ, Colonelcassad, Military Summary, Intel Slava, Estado Mayor UA, Ukraine NOW, IDF, SBU, MAE Rusia | B / C / D |

> ⚠️ **Ninguna fuente garantiza veracidad en zona de guerra.** Los niveles de credibilidad indican el **tipo de fuente**, no la certeza del hecho. Contrasta siempre con **2+ fuentes independientes**.

### 🧠 Niveles de credibilidad

| Nivel | Significado | Ejemplos |
|-------|-------------|----------|
| **A** | Oficial / instrumental (sensor o boletín de autoridad) | USGS, EMSC, GEOFON, NASA EONET, Oref, alerts.com.ua, FCDO travel, IAEA, ONU |
| **B** | Prensa / análisis / OSINT verificable | ISW, Bellingcat, Oryx, Kyiv Independent, Meduza, GDELT, DeepState |
| **C** | Parte implicada (afirmación oficial sin verificar) | Kremlin, OTAN prensa, Pentágono prensa, TASS, RT, IDF, Estado Mayor UA |
| **D** | No verificado | Canales de Telegram sin reputación, Neptun, cuentas anónimas |

---

## 🚀 Instalación rápida

```bash
git clone https://github.com/Condor2026/GEWOM
cd GEWOM
chmod +x install.sh
./install.sh
nano .env      # opcional: claves API
./run.sh
```

Abre 👉 http://127.0.0.1:5000

### 🐧 Linux / macOS

```bash
cd ~/GEWOM
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python GEWOM.py
```

### 🪟 Windows (PowerShell)

```powershell
cd GEWOM
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
python GEWOM.py
```

### Sin `requirements.txt`

```bash
pip install flask requests beautifulsoup4 urllib3
```

### Dependencia opcional (búsqueda nativa de Telegram)

```bash
pip install telethon
```

---

## ⚙️ Configuración

Copiá `.env.example` a `.env` y editá lo que necesites. **Todas las variables son opcionales**; GEWOM arranca sin ninguna clave.

| Variable | Uso |
|----------|-----|
| `MONITOR_HOST` / `MONITOR_PORT` | Servidor local (defecto `127.0.0.1:5000`). Si el puerto está ocupado se busca automáticamente el siguiente libre. |
| `NASA_FIRMS_KEY` | NASA FIRMS (opcional, gratuito) |
| `GDELT_API_KEY` | GDELT Cloud (opcional) |
| `WORLD_MONITOR_KEY` | World Monitor / ACLED (opcional) |
| `ALERTS_UA_TOKEN` | alerts.in.ua (opcional, gratuito) |
| `NEWSAPI_KEY` | Noticias globales (opcional) |
| `OPENSKY_USER` / `OPENSKY_PASS` | Tráfico aéreo (cuenta gratis) |
| `TG_API_ID` / `TG_API_HASH` | Telethon (opcional, `python GEWOM.py --tg-login`) |
| `TG_SESSION` | Nombre del archivo de sesión Telethon (defecto `osint_monitor_tg`) |
| `TG_MESSAGES_PER_CHANNEL` | Mensajes por canal (defecto `12`) |
| `TG_MAX_AGE_HOURS` | Edad máxima de mensajes Telegram (defecto `72`) |
| `FIRMS_MIN_FRP` | FRP mínimo NASA FIRMS (defecto `50`) |
| `WAR_MAX_AGE_H` | Edad máxima de noticias de guerra (defecto `72`) |
| `STATEMENT_MAX_AGE_H` | Edad máxima de comunicados (defecto `72`) |
| `REPORT_INTERVAL_MIN` | Informe automático (defecto `60`, `0`=off) |
| `NTFY_URL` | Notificaciones push a móvil vía ntfy.sh (opcional) |
| `NOTIFY_WEBHOOK_URL` | Webhook Discord/Slack/Teams (opcional) |
| `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` | Bot de Telegram (opcional) |
| `DEEPL_API_KEY` / `LIBRETRANSLATE_URL` / `LIBRETRANSLATE_KEY` | Traducción opcional (sin claves usa Google gtx + MyMemory) |
| `EXTRA_RSS_FEEDS` | Feeds extra separados por coma (`Nombre|URL`) |
| `EXTRA_WAR_FEEDS` | Feeds de prensa extra (`Nombre|URL|A/B/C/D`) |
| `EXTRA_STATEMENT_FEEDS` | Feeds de comunicados extra (`Nombre|URL|A/B/C/D`) |
| `EXTRA_STATE_FEEDS` | Feeds de medios estatales extra (`Nombre|URL|A/B/C/D`) |

---

## 🖥️ Uso

```bash
# Arrancar el servidor (auto-puerto si el 5000 está ocupado)
python GEWOM.py

# Host/puerto personalizados
MONITOR_HOST=0.0.0.0 MONITOR_PORT=8080 python GEWOM.py

# Login único de Telethon (búsqueda nativa de Telegram)
python GEWOM.py --tg-login
```

---

## 🔌 Endpoints API

| Método | Ruta | Descripción |
|--------|------|-------------|
| `GET` | `/api/alerts?force=1` | Alertas agregadas + stats (`force=1` ignora cache) |
| `GET` | `/api/health` | Estado del servidor (versión, uptime, contador de peticiones) |
| `GET` | `/api/sources` | Estado de cada fuente (`ok` / `warn` / `skipped` / `error`, count, error, ms) |
| `GET` | `/api/history?hours=24` | Historial desde SQLite (filtros `source`, `q`, `limit`) |
| `GET` | `/api/export?format=csv` | Exportar historial (`csv` o `json`) |
| `GET/POST` | `/api/telegram/channels` | Listar (GET) / añadir (POST: `username`, `name`, `lang`, `keywords_only`) |
| `DELETE` | `/api/telegram/channels/<id>` | Desactivar canal (built-in) o eliminar (custom) |
| `GET` | `/api/telegram/search?q=` | Buscar canales/grupos públicos (DuckDuckGo + Bing + Telethon opcional) |
| `GET` | `/api/telegram/preview?username=...&q=...` | Vista previa de mensajes de un canal |

---

## 🏗️ Estructura del proyecto

```text
GEWOM/
│
├── .github/
│   ├── ISSUE_TEMPLATE/
│   │   ├── accessibility.md
│   │   ├── bug_report.md
│   │   ├── config.yml
│   │   └── feature_request.md
│   └── PULL_REQUEST_TEMPLATE.md
│
├── .env.example
├── .gitignore
├── CHANGELOG.md
├── CODE_OF_CONDUCT.md
├── CONTRIBUTING.md
├── DISCLAIMER.md
├── GEWOM.py
├── LICENSE
├── README.md
├── SECURITY.md
├── install.sh
├── requirements.txt
└── run.sh
```

---

## 🧪 Ejemplo rápido de la API

```bash
# Alertas actuales (ignorando cache)
curl "http://127.0.0.1:5000/api/alerts?force=1" | jq '.[0]'

# Historial de las últimas 6 horas
curl "http://127.0.0.1:5000/api/history?hours=6" | jq 'length'

# Exportar a CSV
curl -o alerts.csv "http://127.0.0.1:5000/api/export?format=csv"

# Añadir canal de Telegram
curl -X POST "http://127.0.0.1:5000/api/telegram/channels" \
     -H "Content-Type: application/json" \
     -d '{"username":"bellingcat","name":"Bellingcat","lang":"en","keywords_only":false}'
```

---

## 🧠 Cómo funciona la detección de explosiones (heurística)

1. **Recolecta sismos** de USGS + EMSC + GEOFON (M ≥ 2.0–2.5, últimas 24 h).
2. **Fusiona** el mismo evento reportado por varias redes (±120 s, ≤100 km) conservando la clasificación más grave.
3. **Clasifica**:
   - `earthquake` → sismo normal (solo se muestran M ≥ 4.5).
   - `seismic_explosion` → catálogo lo marca como explosión / nuclear.
   - `explosion_candidate` → sismo superficial (≤10 km), M 2.0–5.5 y dentro de zona de conflicto.
   - `nuclear_test_candidate` → sismo superficial M ≥ 3.0 en un sitio de pruebas conocido (Punggye-ri, Novaya Zemlya, Lop Nur).
4. **Correlaciona** con alertas de ataque (`air_raid`, `missile_alert`, `telegram_signal`, etc.) a ≤150 km y ±30 min → sube severidad y añade tag `correlado`.

> ⚠️ Es una **heurística**, no una prueba. Un sismo superficial puede ser natural. La correlación con alertas refuerza la sospecha, no la confirma.

---

## 🔐 Privacidad y seguridad

- GEWOM **corre en tu máquina** (`127.0.0.1:5000` por defecto). No envía datos a terceros salvo las peticiones a las fuentes.
- Las claves API se leen de `.env`, que **no** debe subirse a Git.
- El archivo `alerts_history.db` contiene el historial local; bórralo si compartes la carpeta.
- La búsqueda de Telegram usa **DuckDuckGo HTML** y **Bing HTML** (endpoints públicos). Telethon es opcional y requiere tu sesión.
- Para reportar una vulnerabilidad: ver [SECURITY.md](SECURITY.md). **No abras issues públicos** con detalles.

---

## 🤝 Contribuir

Ver [CONTRIBUTING.md](CONTRIBUTING.md) y [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

- **Issues:** [abrir uno](https://github.com/Condor2026/GEWOM/issues/new/choose)
- **PRs:** [ver abiertos](https://github.com/Condor2026/GEWOM/pulls)
- **Discusiones:** [Discussions](https://github.com/Condor2026/GEWOM/discussions)

---

## ♿ Accesibilidad

Si encuentras un problema de accesibilidad, abre un issue con la plantilla
[accesibilidad](.github/ISSUE_TEMPLATE/accessibility.md) y la etiqueta `accessibility`.
El panel se está alineando con **WCAG 2.1 nivel AA** en la medida de lo posible.

---

## 🔒 Seguridad

Ver [SECURITY.md](SECURITY.md). **No abras issues públicos para vulnerabilidades** — usa [GitHub Security Advisories](https://github.com/Condor2026/GEWOM/security/advisories/new).

---

## 📋 Changelog

Ver [CHANGELOG.md](CHANGELOG.md).

### Resumen v2.6

- 🆕 Auto-puerto si `MONITOR_PORT` está ocupado.
- 🆕 Auto-generación de `.env.example` al primer arranque.
- 🆕 **USGS + EMSC + GEOFON** con fusión de eventos y **heurística de explosión / prueba nuclear**.
- 🆕 **Correlación sísmica** con alertas de ataque (≤150 km, ±30 min).
- 🆕 **Comunicados oficiales** con clasificador multilingüe y detección de viaje nivel 3/4.
- 🆕 **Medios estatales** (TASS, RT, Sputnik, IRNA, Tasnim, Press TV, Xinhua, CGTN, WAFA, SANA, Anadolu, Ukrinform).
- 🆕 **Buscador de Telegram** (DuckDuckGo + Bing + Telethon opcional) y gestión de canales por API.
- 🆕 **Migración automática** de bases SQLite v2.1 sin romper datos.
- 🆕 Variables `NTFY_URL`, `NOTIFY_WEBHOOK_URL`, `TELEGRAM_BOT_TOKEN/CHAT_ID`, `REPORT_INTERVAL_MIN`.
- 🆕 `Retry` HTTP y `ThreadPoolExecutor` en todas las fuentes.
- 🆕 Endpoint `/api/telegram/preview` y `/api/telegram/channels/<id>` (DELETE).
- 🔧 Caché TTL 15s configurable.
- 🔧 Mejor logging por fuente y `SOURCE_STATUS` con `ms` por fuente.

---

## ⚠️ Disclaimer

Proyecto **OSINT puro** con fines de investigación. Las alertas pueden ser **falsos positivos**. **No sustituye** fuentes oficiales ni a las autoridades locales. Ver [DISCLAIMER.md](DISCLAIMER.md).

---

## 📄 Licencia

MIT — ver [LICENSE](LICENSE).

---
````
