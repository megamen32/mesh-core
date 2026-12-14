FROM python:3.12-slim
COPY echo.py /echo.py
USER 65534:65534
EXPOSE 8080
ENTRYPOINT ["python", "-B", "/echo.py"]
