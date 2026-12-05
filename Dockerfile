# Единый путь сборки для локальной машины и CI: требуется только Docker.
# Этап build: официальный образ с JDK 21 + Maven (компилятор остаётся здесь)
# Этап test: юнит- и интеграционные тесты в контейнере
# Этап run: slim-образ только с JRE

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /workspace

# 1) кэшируем зависимости на noop-фазе (пересборка исходников не тянет все зависимости заново)
COPY pom.xml .
COPY audit-starter/pom.xml audit-starter/pom.xml
COPY audit-demo/pom.xml audit-demo/pom.xml
RUN mvn -q -B -DskipTests dependency:go-offline || true

# 2) сборка
COPY audit-starter/src audit-starter/src
COPY audit-demo/src audit-demo/src
RUN mvn -q -B package -DskipTests

# 3) тесты внутри контейнера — тот же путь, что и в CI
FROM build AS test
RUN mvn -q -B test

# 4) рантайм: только JRE, компилятор и Maven не попадают в финальный образ
FROM eclipse-temurin:21-jre-alpine AS run
RUN mkdir -p /var/audit-fallback
COPY --from=build /workspace/audit-demo/target/audit-demo-*.jar /app/app.jar
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
