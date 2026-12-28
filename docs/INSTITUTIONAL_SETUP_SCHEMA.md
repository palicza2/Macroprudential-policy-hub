# Institutional Setup Schema

This document describes the `institutional_setup` table used for the Country Profiles institutional setup section.

## Overview

The institutional setup section displays the framework of macroprudential policy per country: National Macroprudential Authority (NMA), National Designated Authority (NDA), legal basis, and an AI-generated description.

## Data Sources

- **ESRB:** [List of National Macroprudential Authorities and National Designated Authorities in EEA Member States](https://www.esrb.europa.eu/national_policy/shared/pdf/esrb.051126_list_national_macroprudential_authorities_and_national_designated_authorities_in_EEA_Member_States.en.pdf)
- **National sources:** Laws, decisions and authority websites

All 30 countries were compared with the ESRB list of 5 November 2026 on 28 December 2026, and differences were checked in national sources. Points to know:

- **Norway:** the list names the Ministry of Finance for both roles. Norges Bank sets the CCyB under a delegated power.
- **Sweden:** the list names the Riksbank for both roles. It has set the CCyB since 1 April 2026. Finansinspektionen decides the systemic risk buffer (chapter 4 of the Capital Buffers Act) and the G-SII and O-SII buffers (chapter 5).
- **Poland:** the list has Poland in both of its tables. The data follows the one with two institutions, because the Minister of Finance issues the CCyB regulation.
- **Romania:** the list names the National Committee for both roles. The National Bank of Romania puts the buffers in force.
- **Malta:** the decision body follows from Article 7 of the Central Bank of Malta Act. No published decision that names it was found.
- **Cross-check:** `institutional_model` agrees with Table 3.3 of [ECB Occasional Paper No 400](https://www.ecb.europa.eu/pub/pdf/scpops/ecb.op400.en.pdf) for all 27 EU countries (survey of 1 July 2025). The decision texts of Austria, Belgium and France follow its Box 5.2.

## Rules for the data

- `institutional_model` is `unified` when the same institutions have both roles, otherwise `separate`.
- `source_url` points to the page that supports the entry where there is one, otherwise to the website of the authority.

`scripts/tests/test_institutional_setup.py` checks the file.

## Supabase Table Schema

```sql
CREATE TABLE institutional_setup (
    id BIGSERIAL PRIMARY KEY,
    country_iso2 CHAR(2) NOT NULL REFERENCES countries(iso2) ON DELETE CASCADE,
    
    -- Structured data
    macroprudential_authority VARCHAR(300),
    designated_authority VARCHAR(300),
    institutional_model VARCHAR(50),   -- 'unified' | 'separate' | 'central_bank_led'
    legal_basis TEXT,
    decision_making_body VARCHAR(300),
    relationship_to_cb VARCHAR(200),
    key_regulations TEXT[],
    source_url TEXT,
    
    -- AI-generated (optional; can be filled by pipeline)
    ai_description TEXT,
    ai_confidence_score DECIMAL(3,2) CHECK (ai_confidence_score >= 0 AND ai_confidence_score <= 1),
    ai_grounding_notes TEXT,
    ai_sources_cited TEXT[],
    ai_generated_at TIMESTAMPTZ,
    
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(country_iso2)
);
```

## Source file: `data/institutional_setup.json`

The pipeline loads the data from `data/institutional_setup.json`, keyed by ISO2. Each build writes it to the Supabase table, so make corrections in this file. The file includes all 30 EEA countries (EU-27 + Iceland, Liechtenstein, Norway).

```json
{
  "AT": {
    "macroprudential_authority": "Financial Market Stability Board (FMSB)",
    "designated_authority": "Financial Market Authority (FMA)",
    "institutional_model": "separate",
    "legal_basis": "Financial Market Authority Act (FMABG), section 13; Banking Act (BWG), section 23a and following",
    "decision_making_body": "The FMSB recommends; the FMA sets the buffers by regulation, which the Minister of Finance must approve",
    "relationship_to_cb": "OeNB provides analysis and FMSB secretariat; FMA implements instruments",
    "key_regulations": ["FMABG", "BWG", "CRR/CRD IV"],
    "source_url": "https://www.fmsg.at/en/"
  }
}
```

## AI description

For each country with institutional setup data, the pipeline generates:

- **ai_description:** 2–3 paragraph prose describing the institutional framework

Under the text, the page shows the stored `legal_basis` and a link to `source_url`.

The columns `ai_confidence_score`, `ai_grounding_notes` and `ai_sources_cited` are no longer used. The model filled them itself, and every country had a score of 1.0. The build sets them to null.

## Migration

**015_institutional_setup.sql** – Creates the `institutional_setup` table and seeds all 30 EEA countries (ensures countries exist, then inserts institutional data). Safe to re-run (uses ON CONFLICT).
