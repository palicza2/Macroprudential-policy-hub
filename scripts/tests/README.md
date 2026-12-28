# Tesztek

## Offline tesztek (ez a mappa)

A `test_*.py` fájlok hálózat, kulcsok és adatbázis nélkül futnak. Minden pull requesten és minden build előtt lefutnak (`.github/workflows/tests.yml`). Az új `test_*.py` fájlokat a futtatás magától megtalálja.

```bash
python -m unittest discover -s scripts/tests
```

## Integrációs scriptek (`integration/`)

Kézzel futtatandók a repó gyökeréből, az alapértelmezett futtatás kihagyja őket. Ide kerüljön minden teszt, amelyhez hálózat, kulcs vagy adatbázis kell.

- **Gemini kulcs kell:** `debug_dti_lti_extraction.py`, `test_full_pipeline_dti_lti.py`, `test_ai_validation_dk.py`
- **Supabase kell:** `test_supabase_api.py`, `test_supabase_render.py`, `test_complete_supabase_render.py`
- **Offline is fut, de csak kiír, nem ellenőriz:** `test_bbm_dti_lti.py`, `test_dti_lti_extraction.py`

```bash
python scripts/tests/integration/test_bbm_dti_lti.py
```
