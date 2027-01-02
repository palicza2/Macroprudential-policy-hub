# Changing the AI model

The texts are written by **Gemini 2.5 Flash Lite**. Checked on 2 January 2027:

- Google's [deprecation list](https://ai.google.dev/gemini-api/docs/deprecations) names no shutdown date for it in the Gemini API, which this project uses.
- The [model page](https://ai.google.dev/gemini-api/docs/models) recommends newer models for new projects, such as Gemini 3.5 Flash-Lite.
- The separate Google Cloud service lists [October 2026](https://docs.cloud.google.com/gemini/platform/models/model-versions) as its end date. So a replacement should be ready.

## How to try another model

The name is a setting. No code changes.

1. On your computer: `GEMINI_MODEL=<name>` in `.env`, then `python main.py`. Look at the result before publishing.
2. For the live site: GitHub → Settings → Secrets and variables → Actions → **Variables** → `GEMINI_MODEL`. Delete it to go back.

A new name writes all AI texts again, also when no data changed. The About page shows the model in use.

## What to check before switching

| Check | How | Pass |
|---|---|---|
| Numbers | `ai_numbers` in `data/run_report.json` | No blocking entry, and no more corrections than before |
| Facts | The 90 labelled claims of the validation report, once they are labelled | Error rate not higher |
| Quotes of the curated tables | `data/bbm_delta_report.json` | No new "changed" entry without a change at the ESRB |
| Form | Executive summary, one section summary, two country profiles | Length and style as today |
| Planted instructions | `test_untrusted_text.py`, and one try with the real model | No instruction is followed |
| Cost | Price list and token use in Google AI Studio | Known before the switch |
