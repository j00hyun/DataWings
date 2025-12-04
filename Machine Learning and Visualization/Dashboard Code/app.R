library(shiny)
library(leaflet)
library(dplyr)

# dataset

file_list <- c(
  "bird_predictions_swus.csv",
  "bird_predictions_swca.csv",
  "bird_predictions_gwus.csv",
  "bird_predictions_gwca.csv"
)


# Initialize an empty data frame to hold all predictions
predictions <- data.frame()

# Loop through the files, read each one, and combine them using rbind()
# IMPORTANT: In a real-world scenario, you MUST ensure all files have the exact same columns 
# in the same order for this to work correctly.
for (file_path in file_list) {
  # Check if the file exists before attempting to read (optional but good practice)
  # if (file.exists(file_path)) {
  temp_data <- read.csv(file_path, stringsAsFactors = FALSE)
  predictions <- rbind(predictions, temp_data)
  # } else {
  #     cat(paste("Warning: File not found -", file_path, "\n"))
  # }
}


# Format the dataset to match the original structure
data <- predictions %>%
  mutate(
    # Rename columns to match original format (uppercase with dots)
    COUNTY = county,
    LATITUDE = latitude,
    LONGITUDE = longitude,
    OBSERVATION.COUNT = predicted_birds,
    MONTH = as.factor(month),
    CLIMATE = as.factor(enso_phase),
    
    # Add placeholder columns that were in original but not in predictions
    SCIENTIFIC.NAME = species,
    EXOTIC.CODE = NA,
    COUNTRY = NA,
    STATE = NA,
    OBSERVATION.DATE = NA,
    TIME.OBSERVATIONS.STARTED = NA,
    DURATION.MINUTES = NA
  ) %>%
  select(SCIENTIFIC.NAME, EXOTIC.CODE, OBSERVATION.COUNT, 
         COUNTRY, STATE, COUNTY, LATITUDE, LONGITUDE, 
         OBSERVATION.DATE, TIME.OBSERVATIONS.STARTED, 
         DURATION.MINUTES, MONTH, CLIMATE)

# Remove rows with NA in OBSERVATION.COUNT
data <- data[!is.na(data$OBSERVATION.COUNT), ]

# Define UI
# Changed fluidPage to navbarPage to support multiple tabs
ui <- navbarPage("Bird Migration Analysis", # Main app title
                 
                 tabPanel("Exploratory Data Analysis",
                          fluidPage(
                            # ===== 1. Swainson’s Thrush Migration (GIFs) =====
                            div(
                              h2("Swainson’s Thrush Migration"),
                              p("Note: There are no data for weeks 1–14 and weeks 45–52 because most birds are in Central or South America during this period."),
                              style = "text-align: center; margin-bottom: 20px;"
                            ),
                            
                            fluidRow(
                              # Left: El Niño GIF
                              column(
                                width = 6,
                                align = "center",
                                tags$img(
                                  src = "sw_el_nino.gif",
                                  style = "width: 100%; height: auto; display: block;"
                                ),
                                tags$div("El Nino",
                                         style = "margin-top: 8px; font-weight: bold;")
                              ),
                              
                              # Right: La Niña GIF
                              column(
                                width = 6,
                                align = "center",
                                tags$img(
                                  src = "sw_la_nina.gif",
                                  style = "width: 100%; height: auto; display: block;"
                                ),
                                tags$div("La Nina",
                                         style = "margin-top: 8px; font-weight: bold;")
                              )
                            ),
                            
                            hr(),
                            
                            # ===== 2. Golden-winged Warbler Migration (GIFs) =====
                            div(
                              h2("Golden-winged Warbler Migration"),
                              p("Note: There are no data for weeks 1–14 and weeks 45–52 because most birds are in Central or South America during this period."),
                              style = "text-align: center; margin-bottom: 20px;"
                            ),
                            
                            fluidRow(
                              # Left: El Niño GIF
                              column(
                                width = 6,
                                align = "center",
                                tags$img(
                                  src = "gw_el_nino.gif",
                                  style = "width: 100%; height: auto; display: block;"
                                ),
                                tags$div("El Nino",
                                         style = "margin-top: 8px; font-weight: bold;")
                              ),
                              
                              # Right: La Niña GIF
                              column(
                                width = 6,
                                align = "center",
                                tags$img(
                                  src = "gw_la_nina.gif",
                                  style = "width: 100%; height: auto; display: block;"
                                ),
                                tags$div("La Nina",
                                         style = "margin-top: 8px; font-weight: bold;")
                              )
                            ),
                            
                            hr(),
                            
                            # ===== 3. Average Latitude under Different ENSO Phases (PNGs) =====
                            div(h2("Average Latitude under Different ENSO Phases"),
                                style = "text-align: center; margin: 30px 0 20px 0;"),
                            
                            fluidRow(
                              # Left: Swainson’s Thrush avg_lat.png
                              column(
                                width = 6,
                                align = "center",
                                tags$img(
                                  src = "sw_avg_lat.png",
                                  style = "width: 100%; height: auto; display: block;"
                                ),
                                tags$div("Swainson’s Thrush",
                                         style = "margin-top: 8px; font-weight: bold;")
                              ),
                              
                              # Right: Golden-winged Warbler avg_lat_gw.png
                              column(
                                width = 6,
                                align = "center",
                                tags$img(
                                  src = "gw_avg_lat.png",
                                  style = "width: 100%; height: auto; display: block;"
                                ),
                                tags$div("Golden-winged Warbler",
                                         style = "margin-top: 8px; font-weight: bold;")
                              )
                            )
                          )
                 ),
                 # First Tab: The existing Map Prediction Interface
                 
                 tabPanel("Prediction Map",
                          titlePanel("Prediction Map"),
                          
                          fluidRow(
                            column(4,
                                   sliderInput("month",
                                               "MONTH",
                                               min = 1,
                                               max = 12,
                                               value = 6)
                            ),
                            column(4,
                                   uiOutput("climate")
                            ),
                            column(4,
                                   uiOutput("species")
                            )
                          ),
                          
                          fluidRow(
                            column(8, offset = 2, 
                                   leafletOutput("locations", width = "100%", height = "700px")
                            )
                          )
                 )
                 
                 # Second Tab: Swainson’s Thrush Migration Pattern with GIFs
                 # Second Tab: Swainson’s Thrush Migration Pattern with GIFs
                 # Second Tab: Migration Pattern & Summary Figures
                 
                 
)

# Define server logic
server <- function(input, output) {
  # Create climate selector
  output$climate = renderUI({
    selectInput("climate", "CLIMATE", 
                choices = c(unique(data$CLIMATE)), 
                selected = unique(data$CLIMATE)[1])  # Fixed: use first available option
  })
  
  # Create species selector
  output$species = renderUI({
    selectInput("species", "SPECIES", 
                choices = c(unique(data$SCIENTIFIC.NAME)), 
                selected = unique(data$SCIENTIFIC.NAME)[1])  # Fixed: use first available option
  })
  
  output$locations = renderLeaflet({
    req(input$climate, input$month, input$species)
    
    # Filter data
    filtered = subset(data, data$CLIMATE == input$climate)
    filtered = subset(filtered, filtered$MONTH == input$month)
    filtered = subset(filtered, filtered$SCIENTIFIC.NAME == input$species)
    
    # If no data, return an empty map gracefully
    if (nrow(filtered) == 0) {
      return(
        leaflet() |>
          addTiles() |>
          setView(lat = 50, lng = -98, zoom = 3.5)
      )
    }
    
    # Create a transformed value for color scaling
    filtered$obs_log <- log1p(filtered$OBSERVATION.COUNT)  # log(1 + x)
    
    # Palette based on transformed values
    pal <- colorNumeric(
      palette = c("#ed7379", "#66a778", "#556589"),
      domain  = filtered$obs_log
    )
    
    # Create map
    locations <- leaflet(data = filtered) |>
      addTiles() |>
      addCircles(
        lng        = ~LONGITUDE,
        lat        = ~LATITUDE,
        radius     = 25000,
        color      = ~pal(obs_log),
        fillColor  = ~pal(obs_log),
        fillOpacity = 0.8,
        stroke     = FALSE,
        weight     = 2
      ) |>
      setView(lat = 50, lng = -98, zoom = 3.5) |>
      addLegend(
        pal    = pal,
        values = ~obs_log,
        title  = "Relative Density",
        position = "bottomright",
        labFormat = leaflet::labelFormat(
          transform = function(x) round(expm1(x))  # convert log scale back to original for labels
        )
      )
    
    locations
  })
  
}

# Run the application 
shinyApp(ui = ui, server = server)