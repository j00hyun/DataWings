# DataWings
SFU BigData Lab1 Project

## Dashboard Links

### 📊 Historical Analysis & ML Prediction Dashboard

We developed a historical analysis and machine learning–based prediction dashboard using **R (Shiny)**.  
This dashboard visualizes long-term bird migration patterns and model-based abundance predictions under different ENSO phases.

#### 🔗 Live Dashboard
👉 **[View ML & Interactive Dashboard](https://jli624.shinyapps.io/final_dashboard/)**

#### ✨ Key Features
- Historical migration visualization by **week, region, and species**
- **Random Forest–based abundance prediction** under El Niño, Neutral, and La Niña
- Interactive **map-based visualization**
- Filters for **month**, **ENSO phase**, and **species**
- Built using **R, Shiny, and ggplot2**

### 🌍 Real-Time Bird Observation Dashboard

We developed a real-time bird observation dashboard using **AWS QuickSight**.  
The dashboard provides an interactive map that allows users to explore live bird observations across **Canada and the United States**.

#### 🔗 Live Dashboard
👉 **[View Real-Time Dashboard](https://us-west-2.quicksight.aws.amazon.com/sn/account/journey-quicksight/dashboards/f44d5295-2f21-4aaf-a64d-66f7326bce2f/views/4820e29a-6fec-47af-be58-09f0ae77e80e)**

#### ✨ Key Features
- Interactive map-based exploration
- Filter by **date**, **country (CA / US)**, and **species**
- View real-time observation counts and locations
- Built on a real-time data pipeline using **Kafka → S3 → Athena → QuickSight**

#### ⚠️ Access Note
- You may need to **sign in with your AWS account** to view the dashboard.
- Access is restricted to invited users.
