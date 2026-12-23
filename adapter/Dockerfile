FROM registry.redhat.io/openshift4/ose-cli:latest AS oc-bin

FROM registry.access.redhat.com/ubi9/python-311:latest
COPY --from=oc-bin /usr/bin/oc /usr/local/bin/oc
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY adapter.py .
ENTRYPOINT ["python3", "-u", "/app/adapter.py"]
