FROM python:3.12-slim-bookworm
RUN pip install --no-cache-dir --disable-pip-version-check openpyxl==3.1.5 pandas==2.3.3 pypdf==6.1.1 python-docx==1.2.0
ENV PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
WORKDIR /out
