# 부하 테스트용 앱 이미지. 소스에서 바로 bootJar 를 빌드한다 (운영 배포용 /Dockerfile 과 별개).
# src/main/resources/serviceAccountKey.json 이 로컬에 있어야 한다 (FirebaseConfig 가 기동 시 읽음).
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY gradlew settings.gradle build.gradle ./
COPY gradle gradle
COPY src src
RUN --mount=type=cache,target=/root/.gradle \
    chmod +x gradlew && ./gradlew --no-daemon bootJar -x test \
    && cp build/libs/*-SNAPSHOT.jar /app.jar

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app.jar app.jar
EXPOSE 8080
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]
