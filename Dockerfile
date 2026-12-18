FROM python:3.13-slim
WORKDIR /app
COPY . .
ENV HOST=0.0.0.0 ZENITH_DB=/data/checkout.db
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s CMD python -c \
  "import urllib.request,os;urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('PORT','8080')+'/healthz',timeout=2)"
CMD ["python", "serve.py"]
