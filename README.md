# Macroprudential Hub

**Which capital buffers and mortgage limits apply in Europe today?** This project collects the measures published by the **European Systemic Risk Board (ESRB)** and turns them into one website with tables, charts, country profiles and AI-written comments.

**Live site:** [map-hub.paliczek.hu](https://map-hub.paliczek.hu)

## Why it was built

- **To learn:** it is a pilot project to keep up with AI technology by building a complete tool.
- **To ease a real problem:** comparing countries' macroprudential measures still involves a lot of manual work. This takes time, is prone to error, and different interpretations limit comparability.
- **To support experts:** the same rules are applied to every country. The result can serve as a benchmark next to a professional analysis and point to aspects that need a closer manual review. Where the two differ, either one can be corrected, so both improve over time.

This is a demonstration project that shows how an AI tool can be built around official data. It is not an official ESRB product and not advice. Check the original source before you rely on a figure.

## What it shows

| Section | Content |
|---|---|
| **Overview** | AI-written executive summary |
| **Latest News** | Recent macroprudential news with short summaries, search and filters |
| **CCyB** | Countercyclical capital buffer: rates in force, announced rates, history, credit gaps |
| **SyRB** | Systemic risk buffer, split into general and sectoral, with recent decisions |
| **O-SII / G-SII** | Systemically important banks and their buffers |
| **Capital stack** | The highest rate of each buffer per country, added up. This is an upper bound, not the requirement of any bank |
| **Borrower measures** | Adoption of LTV, DSTI, DTI/LTI and similar limits, with comparison tables for LTV and DTI/LTI |
| **Reciprocation** | Which countries apply each other's measures |
| **Country profiles** | Measures in force, history, recent changes, institutions and peers for 31 countries (EEA and the UK) |

The data is updated by a weekly build, so the site can be up to a week behind the ESRB. The ESRB files themselves are also updated only from time to time.

## How it works

There is no application server. A build downloads the data, creates the page and publishes it. Visitors only load the finished page.

```mermaid
flowchart LR
    ESRB[ESRB Excel files] --> ETL[Clean data]
    ETL --> G1{Tables complete?}
    G1 --> VIZ[Charts]
    G1 --> BBM[Borrower measures]
    CUR[Curated LTV and DTI/LTI tables] --> BBM
    VIZ --> AI[AI texts]
    BBM --> AI
    AI --> PROF[Country profiles]
    INST[Institutional data] --> PROF
    PROF --> G2{Texts complete?}
    G2 --> HTML[index.html and reports]
    NEWS[Official news feeds] --> HTML
    G1 -.->|optional| DB[(Supabase)]
    HTML --> PAGES[GitHub Pages]
```

1. **Data:** `etl.py` downloads the ESRB files, cleans them and works out which measures apply today. An announced rate counts only from its start date.
2. **Checks:** the build stops if a core table is empty or a main text is missing. The last version of the site then stays online.
3. **Charts:** Plotly draws interactive charts, plus images for the AI comments.
4. **AI texts:** Gemini writes the comments and summaries.
5. **Page:** Jinja2 puts everything into `index.html`.

Steps whose inputs have not changed are skipped. More detail: [medallion layout and pipeline stages](docs/architecture/MEDALLION_LAYOUT.md).

## How AI is used

The model is **Gemini 2.5 Flash Lite**, called through LangChain during the build only.

- **Text:** it writes chart comments, summaries, country profiles and news summaries, and shortens long legal descriptions to keywords.
- **Calculations:** current rates, trends, totals and lists of recent changes are worked out in code. The model gets the results and puts them into words.
- **Borrower limits:** the LTV and DTI/LTI comparison tables are curated files in this repository, not live AI output. If an ESRB description changes, the build proposes an update for review and does not change the tables. Some ESRB entries are still waiting for review, so the tables are not complete.

**Safeguards**

- Prompts allow a reason or objective only if the data states it.
- If a country text denies a systemic risk buffer that is in force, the figures are shown instead.
- When the model quotes an ESRB description, for example to propose a new borrower limit, the code checks that the quote is really there. Without a valid quote the result is not used. This shows that the passage exists, not that the model understood it correctly.
- Descriptions of institutions show the stored legal basis and a link to the authority. The model is not asked to rate itself.
- Every number in an AI text (rates, counts, dates, law numbers) is compared in code with the input of that text, and with the country it belongs to where the input shows it. A main text with a wrong number is written again, and if the error stays, nothing is published. Texts on single countries and news are left out instead (`utils/number_check.py`).
- An optional LangGraph step checks claims against the data and, if set up, a web search. It is **off by default** (`RUN_GROUNDING`).

**Limits**

- AI texts can still contain mistakes. The number check does not see a right number with a wrong meaning, such as "lowered" for "raised" or a wrong "highest", and there is no evaluation set yet.
- `knowledge_graph/` contains an experimental knowledge graph with retrieval (RAG). It is **switched off**: no text or figure on the site uses it.

## Supabase (optional)

The build can also store the data in a Supabase (Postgres) database, with public read access and write access only for the build. The page carries its own data. It asks the database only if a country profile is missing.

## Project structure

    main.py                  Starts the pipeline
    config.py                Addresses, file paths and model settings
    pipeline/                Orchestrator, stages, quality checks, database writer
    etl.py, esrb_status.py   ESRB data: download, cleaning, what applies today
    ccyb.py, syrb.py, osii.py, capital_overall.py, reciprocation.py
    bbm/                     Borrower-based measures
    country_profiles/        Country profiles
    visualizer.py            Charts
    llm_analysis.py, llm_tasks.py    AI texts
    report_template.html     Page template
    assets/                  Styles and browser code
    data/                    ESRB files, cleaned and curated tables (see data/README.md)
    reports/, figures/       Generated tables, charts and downloads
    migrations/              Database schema
    scripts/tests/           Tests
    docs/                    Notes, some of them out of date

## Run it yourself

You need Python 3.11 and a [Gemini API key](https://ai.google.dev/). A run calls the model, which can cost money.

    pip install -r requirements.txt

Create a `.env` file in the root folder. Never commit it.

    GOOGLE_API_KEY=your_api_key

    # Optional: web search for the grounding check
    CUSTOM_SEARCH_API_KEY=your_key
    GOOGLE_CSE_ID=your_search_engine_id
    SEARCH_ENABLED=1

    # Optional: Supabase
    SUPABASE_URL=https://your-project.supabase.co
    SUPABASE_KEY=your_public_key
    SUPABASE_SERVICE_KEY=your_secret_key
    # ENABLE_SUPABASE writes the data, USE_SUPABASE_FOR_RENDER also reads it
    ENABLE_SUPABASE=false
    USE_SUPABASE_FOR_RENDER=false

    # Optional: check AI claims (extra cost)
    RUN_GROUNDING=false

Then build the page and open `index.html`:

    python main.py

Or with Docker:

    docker-compose run --rm pipeline

Set `FORCE_REBUILD=true` to rebuild everything, even if the inputs have not changed.

## Automated build

`.github/workflows/build.yml` runs every Monday at 06:00 UTC, or by hand under **Actions → Build Dashboard → Run workflow**. It has three jobs, and each needs the one before:

1. **Test:** runs the offline tests, as on every pull request.
2. **Build:** builds the Docker image and runs the pipeline.
3. **Publish:** commits the result to `master`, which GitHub Pages publishes.

If the database rejects a table, the site is still published, but the run is marked as failed. A failed run on `master` opens an issue, or comments on the open one.

It needs these repository secrets:

| Secret | Purpose |
|---|---|
| `GOOGLE_API_KEY` | Gemini |
| `SUPABASE_URL`, `SUPABASE_KEY`, `SUPABASE_SERVICE_KEY` | Database, if used |
| `ENABLE_SUPABASE`, `USE_SUPABASE_FOR_RENDER` | `true` to write to and read from the database |
| `CUSTOM_SEARCH_API_KEY`, `GOOGLE_CSE_ID`, `SEARCH_ENABLED` | Web search of the grounding check, if used |

## Development

The project was developed with the help of AI coding assistants (Cursor and Claude Code), as the commit history shows.

## License

This project is licensed under the [Creative Commons Attribution-NonCommercial 4.0 International License (CC BY-NC 4.0)](https://creativecommons.org/licenses/by-nc/4.0/). The ESRB data belongs to its source and has its own terms of use.
