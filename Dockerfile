# Macroprudential Hub - Pipeline Runner
# Builds the AI-powered dashboard from ESRB data.

# The only place that sets the Python version: the GitHub builds and tests use this image.
FROM python:3.11.18-slim@sha256:460ebf263e489b10d56154d7e3f4380623a3dbbb28c1c71d49a0a9766864801d

WORKDIR /app

# Install dependencies
COPY requirements.txt requirements-lock.txt ./
RUN pip install --no-cache-dir --require-hashes -r requirements-lock.txt
# Stops the build if the lock file does not match requirements.txt
RUN pip install --no-index --dry-run -r requirements.txt && pip check

# Copy application code
COPY . .

# Ensure output directories exist
RUN mkdir -p data figures reports/partials reports/plots reports/downloads

# Run the pipeline (output: index.html, reports/, figures/, data/)
CMD ["python", "main.py"]
