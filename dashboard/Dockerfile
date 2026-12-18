# Reutilise l'image Spark (pandas et pyarrow deja installes) : seules 3 bibliotheques a ajouter
FROM pedali/spark:3.5.3
RUN pip3 install --no-cache-dir streamlit==1.39.0 deltalake==0.21.0 plotly==5.24.1
WORKDIR /app
EXPOSE 8501
CMD ["streamlit", "run", "/app/app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true", "--browser.gatherUsageStats=false"]
