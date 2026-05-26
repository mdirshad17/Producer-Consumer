# 1. Start with the lightweight Alpine Linux image pre-loaded with Java 21
FROM eclipse-temurin:21-jdk-alpine

# 2. Set the working directory inside the container
WORKDIR /app

# 3. Expose port 8080 (the default Spring Boot port)
EXPOSE 8080

# 4. Copy the compiled jar file into the container
# The asterisk (*) ensures it grabs your jar regardless of the exact version number
COPY target/*.jar app.jar

# 5. Run the application
ENTRYPOINT ["java", "-jar", "app.jar"]