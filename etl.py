import pandas as pd
import country_converter as coco
import logging
import re
from pathlib import Path
from utils import clean_columns, find_header_row, extract_rate, ensure_dirs, download_file_safely
from utils.dataframe import ccyb_in_force, ccyb_schedule
from config import FILES
from esrb_status import (
    apply_overview, has_started, overview_syrb, parse_rate, rate_label, retire_replaced, settle_status, workbook_date,
)

logger = logging.getLogger(__name__)

def classify_syrb_exposure(exposure_type, description) -> str:
    """Label a SyRB measure as "General" or by the sector it applies to.

    The ESRB scope column cannot be used alone: it lists some sectoral buffers as
    "Domestic exposures". Whole words are matched because "cre" is in "credit" and
    "rre" is in "current".
    """
    scope = "" if pd.isna(exposure_type) else str(exposure_type).lower()
    desc = "" if pd.isna(description) else str(description).lower()

    # "Domestic (Faroe Islands)": one part of the country, so not the national level
    region = re.fullmatch(r"\s*domestic\s*\(([^)]+)\)\s*", "" if pd.isna(exposure_type) else str(exposure_type), re.I)
    if region:
        return f"{region.group(1)} only"

    sectoral = bool(re.search(r"\bsectoral\b|\bssyrb\b|real estate[- ]related", desc))
    if not sectoral and ("all exposures" in scope or "domestic" in scope):
        return "General"
    # (b.iii) and (b.iv) are the remaining legal and natural persons: more than real estate
    if "(b.iii)" in scope and "(b.iv)" in scope:
        return "Other"

    # The scope column wins when it names the collateral
    text = scope if "secured by" in scope and "(b." not in scope else f"{scope} {desc}"
    residential = bool(re.search(r"\b(residential|rre|housing|mortgages?|households?)\b", text))
    commercial = bool(re.search(r"\b(commercial|cres?|real estate companies)\b", text))
    if (residential and commercial) or "real estate related" in text or "real estate-related" in text:
        return "Real Estate (CRE & RRE)"
    if commercial:
        return "Commercial Real Estate (CRE)"
    if residential:
        return "Residential Real Estate (RRE)"
    return "Other" if sectoral else "General"


class ETLPipeline:
    def __init__(self, data_dir: Path, ccyb_url: str, syrb_url: str, capital_measures_url: str = None):
        self.data_dir = data_dir
        self.ccyb_url = ccyb_url
        self.syrb_url = syrb_url
        self.capital_measures_url = capital_measures_url
        self.ccyb_file = FILES["ccyb_source"]
        self.syrb_file = FILES["syrb_source"]
        self.capital_measures_file = FILES.get("capital_measures_source", None)
        self.measures_overview_file = FILES.get("measures_overview_source", self.syrb_file)

    def _extract_rate_from_text(self, text):
        return parse_rate(text)

    def _overview_syrb(self):
        path = self.capital_measures_file
        if not path or not Path(path).exists():
            return None, {}
        try:
            return overview_syrb(pd.read_excel(path, sheet_name="Overview of measures", header=None))
        except Exception as e:
            logger.warning(f"SyRB levels not read from the ESRB overview: {e}")
            return None, {}

    def _process_syrb(self):
        if not self.syrb_file.exists(): return pd.DataFrame()
        try:
            xl = pd.ExcelFile(self.syrb_file)
            sheet = next((s for s in xl.sheet_names if "SRB" in s or "Systemic" in s), None)
            if not sheet: return pd.DataFrame()

            df_raw = xl.parse(sheet, header=None, nrows=30)
            header_idx = 0
            for i, row in df_raw.iterrows():
                row_str = " ".join(str(v) for v in row).lower()
                if "reference of measure" in row_str or "country" in row_str:
                    header_idx = i
                    break
            
            df = xl.parse(sheet, skiprows=header_idx)
            df = clean_columns(df)
            
            col_map = {}
            for c in df.columns:
                cl = c.lower().strip()
                if 'country' in cl: col_map['country'] = c
                elif 'measure becomes active on' in cl: col_map['date'] = c
                elif 'description of measure' in cl: col_map['description'] = c
                elif 'type of exposures applied to' in cl: col_map['exposure_type'] = c
                elif 'present status of measure' in cl: col_map['status'] = c
                elif 'rate' in cl and 'guide' not in cl: col_map['rate_col'] = c
                elif 'date of revocation' in cl: col_map['revocation_date'] = c
                elif 'reference of measure' in cl: col_map['reference'] = c

            if 'date' not in col_map:
                col_map['date'] = next((c for c in df.columns if 'date' in c.lower()), None)

            if not col_map or 'country' not in col_map: return pd.DataFrame()

            df = df.rename(columns={v: k for k, v in col_map.items()})
            df['date'] = pd.to_datetime(df['date'], errors='coerce')
            df['revocation_date'] = pd.to_datetime(df.get('revocation_date'), errors='coerce')
            
            df = df.dropna(subset=['country'])
            names = df['country'].tolist()
            df['iso2'] = coco.convert(names=names, to='iso2', not_found=None)

            # Rate kinyerés (alapértelmezett)
            df['rate_numeric'] = df['description'].apply(self._extract_rate_from_text)
            # A de-activation text quotes the rate that ended, e.g. "De-activation of the existing 3% ... buffer"
            ended = df['description'].astype(str).str.contains(
                r'\bde-?activation of\b|\bde-?activate an? existing\b', case=False, regex=True
            )
            df.loc[ended, 'rate_numeric'] = 0.0
            if 'rate_col' in df.columns:
                numeric_col_rates = pd.to_numeric(df['rate_col'], errors='coerce')
                # Ha a rate_col értékei < 1 és > 0, akkor valószínűleg tizedes tört (0.5 = 0.5%)
                # Ha > 1, akkor valószínűleg már százalékban van (50 = 50%)
                # De ha a description-ben is van érték, összevetjük
                rate_col_filled = numeric_col_rates.fillna(df['rate_numeric'])
                # Validáció: ha > 3%, ellenőrizzük
                high_rates = rate_col_filled > 3.0
                if high_rates.any():
                    for idx in df[high_rates].index:
                        country = df.at[idx, 'country']
                        rate_val = rate_col_filled.at[idx]
                        desc_val = df.at[idx, 'rate_numeric']
                        raw_rate_col = df.at[idx, 'rate_col'] if 'rate_col' in df.columns else None
                        logger.warning(f"High SyRB rate detected for {country}: rate_col={raw_rate_col}, parsed={rate_val}, description_extracted={desc_val}")
                        # Ha a rate_col értéke > 10 és a description-ben < 10, akkor valószínűleg százalék vs. tizedes hiba
                        if rate_val > 10 and desc_val < 10 and desc_val > 0:
                            logger.warning(f"  -> Possible format error: rate_col seems to be in percentage (divide by 100?), using description value {desc_val}%")
                            rate_col_filled.at[idx] = desc_val
                        elif rate_val > 10:
                            logger.warning(f"  -> Rate > 10% seems unusually high, capping at 10%")
                            rate_col_filled.at[idx] = min(rate_val, 10.0)
                df['rate_numeric'] = rate_col_filled

            # Kategorizálás
            df['exposure_type'] = [
                classify_syrb_exposure(exposure, description)
                for exposure, description in zip(
                    df.get('exposure_type', pd.Series(index=df.index, dtype=object)), df['description']
                )
            ]
            df['syrb_type'] = df['exposure_type'].apply(
                lambda x: 'General' if 'General' in x else 'Regional' if x.endswith(' only') else 'Sectoral'
            )

            # Status and level as they are today, not as on the day the file was written
            df = retire_replaced(settle_status(df, workbook_date(xl)))
            df = apply_overview(df, *self._overview_syrb())

            # --- Trend-specifikus feldolgozás: Duplikáljuk a sorokat a visszavonásokhoz ---
            trend_events = []
            for (country, sy_type), group in df.sort_values('date').groupby(['country', 'syrb_type']):
                group = group.sort_values('date')
                for i, (_, row) in enumerate(group.iterrows()):
                    is_latest = (i == len(group) - 1)
                    status = str(row.get('status', '')).lower()
                    event = row.to_dict()
                    if is_latest and status == 'not active' and pd.isna(row.get('revocation_date')):
                        event['rate_numeric'] = 0.0
                    trend_events.append(event)
                    if not pd.isna(row.get('revocation_date')):
                        rev_event = row.to_dict()
                        rev_event['date'] = row['revocation_date']
                        rev_event['rate_numeric'] = 0.0
                        rev_event['status'] = 'Revoked'
                        trend_events.append(rev_event)
            
            if trend_events:
                df = pd.DataFrame(trend_events)
            
            if 'status' in df.columns:
                rev_mask = df['status'].astype(str).str.contains('Revoked', case=False, na=False)
                df.loc[rev_mask, 'rate_numeric'] = 0.0

            df['rate_min'] = df['rate_min'].where(df['rate_numeric'] > 0, 0.0)
            df['rate_text'] = [rate_label(low, high) for low, high in zip(df['rate_min'], df['rate_numeric'])]
            return df.sort_values(['country', 'date'], ascending=[True, False]).reset_index(drop=True)
        except Exception as e:
            logger.error(f"SyRB Error: {e}")
            return pd.DataFrame()

    def _process_bbm(self):
        """Processes Borrower-Based Measures (LTV, DSTI, etc.) from the BoBM sheet."""
        if not self.syrb_file.exists(): return pd.DataFrame()
        try:
            xl = pd.ExcelFile(self.syrb_file)
            sheet = next((s for s in xl.sheet_names if "BoBM" in s), None)
            if not sheet: return pd.DataFrame()

            df_raw = xl.parse(sheet, header=None, nrows=30)
            header_idx = find_header_row(df_raw)
            
            df = xl.parse(sheet, skiprows=header_idx)
            df = clean_columns(df)
            
            col_map = {}
            for c in df.columns:
                cl = c.lower().strip()
                if 'country' in cl: col_map['country'] = c
                elif 'measure becomes active on' in cl: col_map['date'] = c
                elif 'type of measure' in cl: col_map['measure_type'] = c
                elif 'present status of measure' in cl: col_map['status'] = c
                elif 'description of measure' in cl: col_map['description'] = c
                elif 'date of revocation' in cl: col_map['revocation_date'] = c

            if not col_map or 'country' not in col_map: return pd.DataFrame()

            df = df.rename(columns={v: k for k, v in col_map.items()})
            df['date'] = pd.to_datetime(df['date'], errors='coerce')
            df['revocation_date'] = pd.to_datetime(df.get('revocation_date'), errors='coerce')
            
            df = df.dropna(subset=['country'])
            df['iso2'] = coco.convert(names=df['country'].tolist(), to='iso2', not_found=None)
            
            df = settle_status(df, workbook_date(xl))
            # Határozzuk meg az aktív státuszt
            def check_active(row):
                status = str(row.get('status', '')).lower()
                rev_date = row.get('revocation_date')
                if any(x in status for x in ('not active', 'deactivated', 'revoked', 'expired')):
                    return "Inactive"
                if pd.notna(rev_date) and rev_date <= pd.Timestamp.now():
                    return "Inactive"
                return "Active"

            df['active_status'] = df.apply(check_active, axis=1)
            
            return df.sort_values(['country', 'date'], ascending=[True, False]).reset_index(drop=True)
        except Exception as e:
            logger.error(f"BBM Error: {e}")
            return pd.DataFrame()

    def _process_ccyb(self):
        if not self.ccyb_file.exists(): return pd.DataFrame()
        try:
            xl = pd.ExcelFile(self.ccyb_file)
            df = xl.parse(0, skiprows=find_header_row(xl.parse(0, header=None, nrows=20)))
            df = clean_columns(df)
            col_map = {}
            for c in df.columns:
                cl = c.lower().strip()
                if 'country' in cl: col_map['country'] = c
                elif 'application' in cl: col_map['date'] = c
                elif 'decision on' in cl: col_map['decision_date'] = c
                elif 'ccyb rate' in cl or ('rate' in cl and 'guide' not in cl): col_map['rate'] = c
                elif 'justification' in cl and 'exceptional' not in cl: col_map['justification'] = c
                elif 'type of setting' in cl: col_map['status'] = c

            if 'date' not in col_map and 'decision_date' in col_map: col_map['date'] = col_map['decision_date']
            if not col_map or 'rate' not in col_map: return pd.DataFrame()

            df = df.rename(columns={v: k for k, v in col_map.items()})
            df['date'] = pd.to_datetime(df['date'], errors='coerce')
            df = df.dropna(subset=['date', 'country'])
            df['iso2'] = coco.convert(names=df['country'].tolist(), to='iso2', not_found=None)
            df['iso3'] = coco.convert(names=df['country'].tolist(), to='iso3', not_found=None)
            from utils import extract_rate
            df['rate'] = df['rate'].apply(extract_rate)
            gap_col = next((c for c in df.columns if 'gap' in c.lower() and 'additional' not in c.lower()), None)
            df['credit_gap'] = pd.to_numeric(df[gap_col], errors='coerce') if gap_col else float('nan')  # not reported stays empty, it is not 0
            return df.sort_values(['country', 'date'], ascending=[True, False]).reset_index(drop=True)
        except Exception as e:
            logger.error(f"CCyB Error: {e}")
            return pd.DataFrame()

    def _process_osii(self):
        """
        Extract GSII/O-SII buffer rates from the ESRB capital-based measures workbook.
        The "Overview of measures" sheet has a hierarchical structure:
        - Row 4: Header row
        - Column 0: Country name
        - Column 6: G-SII/O-SII buffer (text format like "7 banks: 0.5%-2%")
        """
        # Először próbáljuk az új capital-based measures fájlt
        if self.capital_measures_file and Path(self.capital_measures_file).exists():
            try:
                xl = pd.ExcelFile(self.capital_measures_file)
                # Az "Overview of measures" sheet tartalmazza az adatokat
                if "Overview of measures" in xl.sheet_names:
                    return self._parse_capital_overview_sheet(xl, "Overview of measures")
            except Exception as e:
                logger.warning(f"Failed to read capital-based measures file for GSII/O-SII: {e}")
        
        # Fallback: próbáljuk a régi measures_overview fájlt
        if self.measures_overview_file and Path(self.measures_overview_file).exists():
            try:
                xl = pd.ExcelFile(self.measures_overview_file)
                sheet = next((s for s in xl.sheet_names if "O-SII" in s.upper() or "OSII" in s.upper()), None)
                if sheet:
                    return self._parse_osii_sheet(xl, sheet)
            except Exception as e:
                logger.warning(f"Failed to read measures overview file for O-SII: {e}")
        
        return pd.DataFrame()
    
    def _parse_capital_overview_sheet(self, xl, sheet_name):
        """Parse the Overview of measures sheet to extract GSII/O-SII rates with individual bank details."""
        try:
            df_raw = xl.parse(sheet_name, header=None)
            
            # Header row is row 4 (index 4)
            header_row = 4
            if len(df_raw) <= header_row:
                return pd.DataFrame()
            
            # Column mapping:
            # Col 0: Country (or empty for bank rows)
            # Col 1: Bank name (for individual banks)
            # Col 2: LEI code
            # Col 5: G-SII buffer
            # Col 6: O-SII buffer
            results = []
            current_country = None
            current_iso2 = None
            
            for idx in range(header_row + 1, len(df_raw)):
                row = df_raw.iloc[idx]
                col0_val = row.iloc[0] if len(row) > 0 else None
                col1_val = row.iloc[1] if len(row) > 1 else None
                
                # Convert to strings, handling NaN and empty values
                col0 = ""
                if pd.notna(col0_val):
                    col0 = str(col0_val).strip()
                    if col0 == "nan" or not col0:
                        col0 = ""
                
                col1 = ""
                if pd.notna(col1_val):
                    col1 = str(col1_val).strip()
                    if col1 == "nan" or not col1:
                        col1 = ""
                
                # Check if this is a country row (has country name in col 0, no meaningful bank name in col 1)
                if col0 and len(col0) > 2 and (not col1 or len(col1) < 3):
                    # Skip authority rows
                    if any(term in col0.lower() for term in ["bank", "authority", "central", "national", "supervisory", "finanzmarktaufsicht", "minister", "commission", "komisja", "banca", "banco", "eesti", "footnotes", "finanssivalvonta", "finansinspektionen", "autorit", "haut conseil", "bundesanstalt"]):
                        continue
                    iso2 = coco.convert(names=[col0], to='iso2', not_found=None)
                    if isinstance(iso2, list):
                        iso2 = iso2[0] if iso2 else None
                    # Unknown names come back unchanged (e.g. "Norwegian Ministry of Finance"):
                    # those are authorities listed under the country, not a new country.
                    if iso2 and len(str(iso2)) == 2:
                        current_country, current_iso2 = col0, iso2
                    continue
                
                # Check if this is a bank row (has bank name in col 1, even if col0 is empty/NaN)
                # Bank rows have meaningful text in col1 (length > 3 to include short bank names like "MBH")
                # Exclude authority/supervisory body names (these are typically in col0, not col1)
                # Bank names are typically long strings in col1, while authorities are in col0
                # Reduced minimum length from 10 to 3 to include banks with short names (e.g., "MBH")
                is_bank_row = col1 and len(str(col1).strip()) > 3 and current_country and (not col0 or len(str(col0).strip()) < 3)
                
                if is_bank_row:
                    bank_name = col1
                    lei_code = str(row.iloc[2]).strip() if len(row) > 2 and pd.notna(row.iloc[2]) else ""
                    
                    # Extract G-SII buffer (col 5)
                    gsii_rate = None
                    if len(row) > 5:
                        col5_val = row.iloc[5]
                        if pd.notna(col5_val):
                            try:
                                if isinstance(col5_val, (int, float)):
                                    gsii_rate = float(col5_val)
                                else:
                                    gsii_val = str(col5_val).strip().replace(',', '.')
                                    if gsii_val and gsii_val != "nan" and gsii_val:
                                        gsii_rate = float(gsii_val)
                            except (ValueError, TypeError):
                                pass
                    
                    # Extract O-SII buffer (col 6)
                    osii_rate = None
                    if len(row) > 6:
                        col6_val = row.iloc[6]
                        if pd.notna(col6_val):
                            try:
                                if isinstance(col6_val, (int, float)):
                                    osii_rate = float(col6_val)
                                else:
                                    osii_val = str(col6_val).strip().replace(',', '.')
                                    # Skip text descriptions like "10 banks: 0.45%-1.75%"
                                    if osii_val and osii_val != "nan" and not any(x in osii_val.lower() for x in ["banks", "bank"]):
                                        osii_rate = float(osii_val)
                            except (ValueError, TypeError):
                                pass
                    
                    # Use O-SII rate if available, otherwise G-SII rate
                    # If both are None, set rate to 0.0 (bank exists but no buffer requirement)
                    rate = osii_rate if osii_rate is not None else (gsii_rate if gsii_rate is not None else 0.0)
                    buffer_type = "O-SII" if osii_rate is not None and osii_rate > 0 else ("G-SII" if gsii_rate is not None and gsii_rate > 0 else "O-SII")
                    
                    # Include all banks, even if rate is 0 (they might have other buffer requirements or be listed for completeness)
                    if bank_name and current_country:
                        results.append({
                            'country': current_country,
                            'iso2': current_iso2,
                            'bank_name': bank_name,
                            'lei_code': lei_code,
                            'rate_numeric': rate,
                            'rate_text': f"{rate:.2f}%",
                            'buffer_type': buffer_type,
                            'gsii_rate': gsii_rate,
                            'osii_rate': osii_rate,
                            'date': pd.Timestamp.now(),
                            'status': 'Active'
                        })
            
            if not results:
                return pd.DataFrame()
            
            df = pd.DataFrame(results)
            return df.sort_values(['country', 'rate_numeric'], ascending=[True, False]).reset_index(drop=True)
        except Exception as e:
            logger.error(f"Error parsing capital overview sheet: {e}")
            import traceback
            logger.error(traceback.format_exc())
            return pd.DataFrame()
    
    def _extract_max_rate_from_text(self, text):
        """Extract maximum rate from text like '7 banks: 0.5%-2%' or '0.5%-2%'."""
        if not text or pd.isna(text):
            return 0.0
        text = str(text).replace(',', '.')
        # Find all percentage values
        matches = re.findall(r'(\d+(?:\.\d+)?)\s*%', text)
        if matches:
            rates = [float(r) for r in matches if 0 <= float(r) <= 20.0]  # Reasonable range
            return max(rates) if rates else 0.0
        return 0.0
    
    def _parse_osii_sheet(self, xl, sheet_name):
        """Parse GSII/O-SII sheet from Excel file."""
        try:
            df_raw = xl.parse(sheet_name, header=None, nrows=30)
            header_idx = find_header_row(df_raw)
            df = xl.parse(sheet_name, skiprows=header_idx)
            df = clean_columns(df)

            col_map = {}
            for c in df.columns:
                cl = c.lower().strip()
                if "country" in cl:
                    col_map["country"] = c
                elif "present status" in cl or "status" in cl:
                    col_map["status"] = c
                elif "measure becomes active on" in cl or ("active" in cl and "date" in cl) or "date" in cl:
                    col_map["date"] = c
                elif ("buffer" in cl and "rate" in cl) or (cl == "rate") or ("rate" in cl and "guide" not in cl):
                    col_map["rate_col"] = c
                elif "description" in cl:
                    col_map["description"] = c

            if "country" not in col_map:
                return pd.DataFrame()

            df = df.rename(columns={v: k for k, v in col_map.items()})
            df["date"] = pd.to_datetime(df.get("date"), errors="coerce")
            df = df.dropna(subset=["country"])
            df["iso2"] = coco.convert(names=df["country"].tolist(), to="iso2", not_found=None)

            # Rate extraction: először rate_col, majd description fallback
            if "rate_col" in df.columns:
                numeric_rates = pd.to_numeric(df["rate_col"], errors="coerce")
                df["rate_numeric"] = numeric_rates.fillna(0.0)
            else:
                df["rate_numeric"] = 0.0
            
            # Ha nincs rate_col vagy üres, próbáljuk a description-ből
            if "description" in df.columns:
                desc_rates = df["description"].apply(self._extract_rate_from_text)
                df["rate_numeric"] = df["rate_numeric"].where(df["rate_numeric"] > 0, desc_rates)
            
            # Validáció: ha > 3%, logoljuk
            high_rates = df[df["rate_numeric"] > 3.0]
            if not high_rates.empty:
                for _, row in high_rates.iterrows():
                    logger.warning(f"High GSII/O-SII rate detected for {row.get('country', 'Unknown')}: {row['rate_numeric']}%")
            
            df["rate_text"] = df["rate_numeric"].apply(lambda x: f"{x}%" if pd.notna(x) and x > 0 else "0% / Inactive")
            return df.sort_values(["country", "date"], ascending=[True, False]).reset_index(drop=True)
        except Exception as e:
            logger.error(f"GSII/O-SII Error: {e}")
            return pd.DataFrame()

    def calculate_trends(self, ccyb_df, syrb_df, bbm_df=None):
        agg_trend_ccyb = pd.DataFrame()
        syrb_trend = pd.DataFrame()
        bbm_trend = pd.DataFrame()
        today = pd.Timestamp.now().normalize()

        if not ccyb_df.empty:
            # Announcements that were cancelled before they started must not count
            pivot = ccyb_schedule(ccyb_df).pivot_table(index='date', columns='country', values='rate', aggfunc='last')
            full_idx = pd.date_range(start=pivot.index.min(), end=today, freq='D')
            pivot_filled = pivot.reindex(full_idx).ffill().fillna(0)
            counts = (pivot_filled > 0.0001).sum(axis=1)
            agg_trend_ccyb = pd.DataFrame({'date': counts.index, 'n_positive': counts.values}).reset_index(drop=True)

        if not syrb_df.empty:
            df = syrb_df.dropna(subset=['date'])
            def get_country_count_series(subset):
                if subset.empty: return pd.Series(dtype=float)
                
                # Szigorúbb logika: országonként és dátumonként nézzük, van-e aktív mérés
                # Előbb aggregáljuk a napi állapotot országonként
                subset = subset.copy()
                # Ha egy nap több bejegyzés van, az utolsó (legfrissebb) döntés számít
                daily = subset.sort_values('date').groupby(['date', 'country'])['rate_numeric'].last().reset_index()
                
                # Pivot országonként
                p = daily.pivot(index='date', columns='country', values='rate_numeric')
                
                # Idővonal kiterjesztése a mai napig
                full_range = pd.date_range(start=p.index.min(), end=today, freq='D')
                p_filled = p.reindex(full_range).ffill().fillna(0)
                
                # Számoljuk az országokat, ahol a ráta > 0
                return (p_filled > 0.0001).sum(axis=1)

            gen_counts = get_country_count_series(df[df['syrb_type'] == 'General'])
            sec_counts = get_country_count_series(df[df['syrb_type'] == 'Sectoral'])
            if not gen_counts.empty or not sec_counts.empty:
                all_dates = gen_counts.index.union(sec_counts.index)
                res = pd.DataFrame(index=all_dates)
                res['General SyRB'] = gen_counts.reindex(all_dates).ffill().fillna(0)
                res['Sectoral SyRB'] = sec_counts.reindex(all_dates).ffill().fillna(0)
                res['date'] = res.index
                syrb_trend = res.reset_index(drop=True)

        if bbm_df is not None and not bbm_df.empty:
            # BBM Trend: Országok száma, ahol legalább egy aktív BBM van
            df = bbm_df.dropna(subset=['date']).copy()
            
            # Készítünk egy eseménylistát (aktiválás és deaktiválás)
            events = []
            for _, row in df.iterrows():
                # Aktiválás
                events.append({'date': row['date'], 'country': row['country'], 'change': 1})
                # Deaktiválás (ha van)
                if pd.notna(row.get('revocation_date')):
                    events.append({'date': row['revocation_date'], 'country': row['country'], 'change': -1})
                elif 'status' in row and any(s in str(row['status']).lower() for s in ['deactivated', 'revoked', 'expired']):
                    # Ha a státusz inaktív de nincs visszavonási dátum, akkor feltételezzük 
                    # (ez bizonytalanabb, de a BoBM táblában gyakran így van)
                    pass

            if events:
                ev_df = pd.DataFrame(events).sort_values('date')
                # Országonkénti aktív mérések száma az időben
                # Pivot: index=date, columns=country, values=count
                # Ezt trükkösebben kell: minden országra külön kiszámoljuk az aktív mérések számát
                all_countries = ev_df['country'].unique()
                all_dates = pd.date_range(start=ev_df['date'].min(), end=today, freq='D')
                
                country_states = pd.DataFrame(index=all_dates)
                for c in all_countries:
                    c_ev = ev_df[ev_df['country'] == c].groupby('date')['change'].sum().reindex(all_dates).fillna(0).cumsum()
                    country_states[c] = (c_ev > 0).astype(int)
                
                bbm_trend = pd.DataFrame({
                    'date': all_dates,
                    'n_countries': country_states.sum(axis=1)
                }).reset_index(drop=True)

        return agg_trend_ccyb, syrb_trend, bbm_trend

    @staticmethod
    def _read_parquet(path: Path) -> pd.DataFrame:
        if path is None or not Path(path).exists():
            return pd.DataFrame()
        try:
            return pd.read_parquet(path)
        except Exception as exc:
            logger.warning("Could not read %s: %s", path, exc)
            return pd.DataFrame()

    @staticmethod
    def _write_parquet(df: pd.DataFrame, path: Path) -> None:
        if df is None or df.empty:
            return
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path)

    @staticmethod
    def _ccyb_rates(df: pd.DataFrame) -> dict:
        return dict(zip(df["country"], df["rate"])) if not df.empty else {}

    @staticmethod
    def _get_latest(df: pd.DataFrame) -> pd.DataFrame:
        if df is None or df.empty:
            return pd.DataFrame()
        if "date" not in df.columns or "country" not in df.columns:
            return df
        return df.sort_values("date").groupby("country").tail(1).reset_index(drop=True)

    @staticmethod
    def _latest_osii(osii_df: pd.DataFrame) -> pd.DataFrame:
        if osii_df is None or osii_df.empty:
            return pd.DataFrame()
        if "status" in osii_df.columns:
            return osii_df[osii_df["status"] == "Active"].reset_index(drop=True)
        return osii_df.copy()

    def download_bronze(self) -> None:
        """Fetch ESRB Excel files; identical bytes are not overwritten."""
        download_file_safely(self.syrb_url, self.syrb_file)
        download_file_safely(self.ccyb_url, self.ccyb_file)
        if self.capital_measures_url and self.capital_measures_file:
            download_file_safely(self.capital_measures_url, self.capital_measures_file)

    def _reciprocation_paths(self):
        return {
            "measures": self.data_dir / "reciprocation_measures.parquet",
            "matrix": self.data_dir / "reciprocation_matrix.parquet",
            "meta": self.data_dir / "reciprocation_meta.json",
        }

    def _save_reciprocation(self, data: dict) -> None:
        import json
        paths = self._reciprocation_paths()
        measures = data.get("measures_df")
        matrix = data.get("matrix_df")
        if measures is not None and not measures.empty:
            measures.to_parquet(paths["measures"])
        if matrix is not None and not matrix.empty:
            matrix.to_parquet(paths["matrix"])
        paths["meta"].write_text(
            json.dumps({"country_columns": data.get("country_columns") or []}, ensure_ascii=False),
            encoding="utf-8",
        )

    def _load_reciprocation(self) -> dict:
        import json
        paths = self._reciprocation_paths()
        country_columns = []
        if paths["meta"].exists():
            try:
                country_columns = json.loads(paths["meta"].read_text(encoding="utf-8")).get("country_columns") or []
            except (OSError, json.JSONDecodeError):
                country_columns = []
        return {
            "measures_df": self._read_parquet(paths["measures"]),
            "matrix_df": self._read_parquet(paths["matrix"]),
            "country_columns": country_columns,
        }

    def load_silver(self) -> dict:
        """Load processed parquet, snapshots, trends, and reciprocation from disk."""
        logger.info("   -> Loading silver from parquet (bronze unchanged)")
        ccyb_df = self._read_parquet(FILES["ccyb_processed"])
        syrb_df = self._read_parquet(FILES["syrb_processed"])
        bbm_df = self._read_parquet(FILES["bbm_processed"])
        osii_df = self._read_parquet(FILES["osii_processed"])
        stored_ccyb = self._read_parquet(FILES["latest_ccyb"])
        # An announced rate can start without any change in the Excel file
        latest_ccyb = ccyb_in_force(ccyb_df)
        new_rates = self._ccyb_rates(latest_ccyb) != self._ccyb_rates(stored_ccyb)
        if new_rates:
            logger.info("   -> CCyB rates in force changed since the last run")
            self._write_parquet(latest_ccyb, FILES["latest_ccyb"])
        # The same goes for listed measures that had not started when the file was written
        new_measures = has_started(syrb_df) or has_started(bbm_df)
        if new_measures:
            logger.info("   -> A listed measure has started since the last run")
            syrb_df, bbm_df = self._process_syrb(), self._process_bbm()
            self._write_parquet(syrb_df, FILES["syrb_processed"])
            self._write_parquet(bbm_df, FILES["bbm_processed"])
            self._write_parquet(self._get_latest(syrb_df), FILES["latest_syrb"])
            self._write_parquet(bbm_df[bbm_df["active_status"] == "Active"].reset_index(drop=True), FILES["latest_bbm"])
        latest_syrb = self._read_parquet(FILES["latest_syrb"])
        latest_bbm = self._read_parquet(FILES["latest_bbm"])
        latest_osii = self._read_parquet(FILES["latest_osii"])
        if latest_syrb.empty:
            latest_syrb = self._get_latest(syrb_df)
        if latest_bbm.empty and not bbm_df.empty:
            latest_bbm = bbm_df[bbm_df["active_status"] == "Active"].reset_index(drop=True)
        if latest_osii.empty:
            latest_osii = self._latest_osii(osii_df)
        agg_trend = self._read_parquet(FILES["trend_ccyb"])
        syrb_trend = self._read_parquet(FILES["trend_syrb"])
        bbm_trend = self._read_parquet(FILES["trend_bbm"])
        if new_rates or new_measures or agg_trend.empty or syrb_trend.empty or bbm_trend.empty:
            agg_trend, syrb_trend, bbm_trend = self.calculate_trends(ccyb_df, syrb_df, bbm_df)
        return {
            "ccyb_df": ccyb_df,
            "syrb_df": syrb_df,
            "bbm_df": bbm_df,
            "agg_trend_df": agg_trend,
            "syrb_trend_df": syrb_trend,
            "bbm_trend_df": bbm_trend,
            "latest_ccyb_df": latest_ccyb,
            "latest_syrb_df": latest_syrb,
            "latest_bbm_df": latest_bbm,
            "osii_df": osii_df,
            "latest_osii_df": latest_osii,
            "reciprocation_data": self._load_reciprocation(),
        }

    def _persist_silver(self, payload: dict) -> None:
        self._write_parquet(payload.get("ccyb_df"), FILES["ccyb_processed"])
        self._write_parquet(payload.get("syrb_df"), FILES["syrb_processed"])
        self._write_parquet(payload.get("bbm_df"), FILES["bbm_processed"])
        self._write_parquet(payload.get("osii_df"), FILES["osii_processed"])
        self._write_parquet(payload.get("latest_ccyb_df"), FILES["latest_ccyb"])
        self._write_parquet(payload.get("latest_syrb_df"), FILES["latest_syrb"])
        self._write_parquet(payload.get("latest_bbm_df"), FILES["latest_bbm"])
        self._write_parquet(payload.get("latest_osii_df"), FILES["latest_osii"])
        self._write_parquet(payload.get("agg_trend_df"), FILES["trend_ccyb"])
        self._write_parquet(payload.get("syrb_trend_df"), FILES["trend_syrb"])
        self._write_parquet(payload.get("bbm_trend_df"), FILES["trend_bbm"])
        recip = payload.get("reciprocation_data")
        if recip:
            self._save_reciprocation(recip)

    def run_pipeline(self, skip_ccyb: bool = False, skip_measures: bool = False, skip_capital: bool = False):
        """
        Parse bronze Excel into silver parquet.

        skip_* reuses existing parquet for that source when the workbook hash
        and parser fingerprint are unchanged. Downloads happen in download_bronze().
        """
        if skip_ccyb:
            logger.info("   -> CCyB: reuse parquet")
            ccyb_df = self._read_parquet(FILES["ccyb_processed"])
        else:
            ccyb_df = self._process_ccyb()

        if skip_measures:
            logger.info("   -> SyRB/BBM: reuse parquet")
            syrb_df = self._read_parquet(FILES["syrb_processed"])
            bbm_df = self._read_parquet(FILES["bbm_processed"])
            # SyRB levels also come from the capital overview
            if not skip_capital or has_started(syrb_df) or has_started(bbm_df):
                syrb_df, bbm_df = self._process_syrb(), self._process_bbm()
            reciprocation_data = self._load_reciprocation()
        else:
            syrb_df = self._process_syrb()
            bbm_df = self._process_bbm()
            from reciprocation import process_reciprocation_matrix
            reciprocation_data = process_reciprocation_matrix(self.measures_overview_file)

        if skip_capital:
            logger.info("   -> O-SII: reuse parquet")
            osii_df = self._read_parquet(FILES["osii_processed"])
        else:
            osii_df = self._process_osii()

        agg_trend, syrb_trend, bbm_trend = self.calculate_trends(ccyb_df, syrb_df, bbm_df)
        latest_syrb = self._get_latest(syrb_df)
        latest_ccyb = ccyb_in_force(ccyb_df)
        latest_bbm = (
            bbm_df[bbm_df["active_status"] == "Active"].reset_index(drop=True)
            if not bbm_df.empty
            else pd.DataFrame()
        )
        latest_osii = self._latest_osii(osii_df)

        payload = {
            "ccyb_df": ccyb_df,
            "syrb_df": syrb_df,
            "bbm_df": bbm_df,
            "agg_trend_df": agg_trend,
            "syrb_trend_df": syrb_trend,
            "bbm_trend_df": bbm_trend,
            "latest_ccyb_df": latest_ccyb,
            "latest_syrb_df": latest_syrb,
            "latest_bbm_df": latest_bbm,
            "osii_df": osii_df,
            "latest_osii_df": latest_osii,
            "reciprocation_data": reciprocation_data,
        }
        self._persist_silver(payload)
        return payload
