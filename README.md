# Running the Airflow Demo Locally

Follow the steps below to run the Airflow demo environment on your machine.

## 1. Install Docker Desktop
Download and install Docker Desktop from the official website:

https://www.docker.com/products/docker-desktop/

## 2. Install Astro CLI
Install the Astronomer CLI by following the official installation guide:

https://www.astronomer.io/docs/astro/cli/install-cli

## 3. Start Docker
Launch **Docker Desktop** and make sure it is running before proceeding.

## 4. Navigate to the Project Directory
Open your terminal and move into the cloned `airflow-demo` repository:

```bash
cd airflow-demo
```

## 5. Start the Local Airflow Environment
```bash
astro dev start
```

## 6. Open Airflow UI
After the environment starts, open:

http://localhost:8080

## 7. Start your own Airflow environment
Create a new folder and navigate to it in your terminal. Run the command below and it will create an empty Airflow environment for you.
```bash
astro dev init
```

