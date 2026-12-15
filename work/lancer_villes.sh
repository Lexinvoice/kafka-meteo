#!/bin/bash
# lance un producteur par ville en arriere-plan (logs dans work/logs)
cd "$(dirname "$0")"
INTERVALLE=${1:-60}

while read -r ville pays; do
  nohup python current_weather.py --ville "$ville" --pays "$pays" --intervalle "$INTERVALLE" \
    > "logs/producteur_$ville.log" 2>&1 &
  echo "$ville ($pays) lance"
done <<LISTE
Paris France
Lyon France
Dakar Senegal
Sydney Australie
Reykjavik Islande
LISTE
