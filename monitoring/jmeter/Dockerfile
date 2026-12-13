# 부하 테스트용 JMeter 이미지 (JMeter 5.6.3 + jmeter-prometheus-plugin 0.7.1)
# compose 네트워크 안에서 nginx 로 바로 쏜다. Windows 호스트 -> Docker 포트 포워딩을 거치면
# 연결이 한꺼번에 몰릴 때 Connection refused 가 섞여 나와서 서버 결과와 구분이 안 된다.
FROM eclipse-temurin:21-jre

ARG JMETER_VERSION=5.6.3
ARG JMETER_SHA512=5978a1a35edb5a7d428e270564ff49d2b1b257a65e17a759d259a9283fc17093e522fe46f474a043864aea6910683486340706d745fcdf3db1505fd71e689083
ARG PROM_PLUGIN_VERSION=0.7.1
ARG PROM_PLUGIN_SHA256=597f38755cd0b3d5c1837c30fd377144387ddea56bd4d16deb1d3bc05b11d370

RUN set -eux; \
    apt-get update; apt-get install -y --no-install-recommends curl; rm -rf /var/lib/apt/lists/*; \
    curl -fsSL -o /tmp/jmeter.tgz https://dlcdn.apache.org/jmeter/binaries/apache-jmeter-${JMETER_VERSION}.tgz \
      || curl -fsSL -o /tmp/jmeter.tgz https://archive.apache.org/dist/jmeter/binaries/apache-jmeter-${JMETER_VERSION}.tgz; \
    echo "${JMETER_SHA512}  /tmp/jmeter.tgz" | sha512sum -c -; \
    tar -xzf /tmp/jmeter.tgz -C /opt; mv /opt/apache-jmeter-${JMETER_VERSION} /opt/jmeter; rm /tmp/jmeter.tgz; \
    curl -fsSL -o /opt/jmeter/lib/ext/jmeter-prometheus-plugin-${PROM_PLUGIN_VERSION}.jar \
      https://github.com/johrstrom/jmeter-prometheus-plugin/releases/download/${PROM_PLUGIN_VERSION}/jmeter-prometheus-plugin-${PROM_PLUGIN_VERSION}.jar; \
    echo "${PROM_PLUGIN_SHA256}  /opt/jmeter/lib/ext/jmeter-prometheus-plugin-${PROM_PLUGIN_VERSION}.jar" | sha256sum -c -

ENV PATH=/opt/jmeter/bin:$PATH
COPY run.sh /run.sh
RUN chmod +x /run.sh
EXPOSE 9270
ENTRYPOINT ["/run.sh"]
