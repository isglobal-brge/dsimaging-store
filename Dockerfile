FROM python:3.11-slim
WORKDIR /app
COPY . /app
RUN pip install --no-cache-dir . && dsimaging bundled install --root /opt/dsimaging/backend \
    && useradd --uid 10001 --create-home manager && mkdir /state \
    && chown -R manager:manager /state /opt/dsimaging/backend
USER 10001:10001
ENV DSIMAGING_HOME=/state DSIMAGING_BUNDLED_BIN_HOME=/opt/dsimaging/backend DSIMAGING_BUNDLED_HOST=0.0.0.0
EXPOSE 8501 19010
ENTRYPOINT ["dsimaging"]
CMD ["start", "--host", "0.0.0.0", "--no-browser"]
