#!/bin/bash
# Consumer Lag Analysis Script
# Usage: ./consumer-lag-check.sh <bootstrap-server> [group-name]

BOOTSTRAP_SERVER="${1:-localhost:9092}"
GROUP="${2:-}"

echo "=============================================="
echo "Consumer Lag Analysis"
echo "Bootstrap Server: $BOOTSTRAP_SERVER"
echo "Timestamp: $(date)"
echo "=============================================="

if [ -n "$GROUP" ]; then
    # Specific group analysis
    echo -e "\nAnalyzing consumer group: $GROUP"
    echo "----------------------------------------------"
    
    kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVER" \
        --group "$GROUP" --describe 2>/dev/null
    
    # Calculate total lag
    TOTAL_LAG=$(kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVER" \
        --group "$GROUP" --describe 2>/dev/null | \
        awk 'NR>1 && $6 ~ /^[0-9]+$/ {sum += $6} END {print sum}')
    
    echo -e "\nTotal lag for $GROUP: ${TOTAL_LAG:-0} messages"
    
    # Check group state
    echo -e "\nGroup members:"
    kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVER" \
        --group "$GROUP" --describe --members 2>/dev/null
    
    echo -e "\nGroup state:"
    kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVER" \
        --group "$GROUP" --describe --state 2>/dev/null
else
    # All groups analysis
    echo -e "\nAnalyzing all consumer groups..."
    echo "----------------------------------------------"
    
    GROUPS=$(kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVER" --list 2>/dev/null)
    
    if [ -z "$GROUPS" ]; then
        echo "No consumer groups found"
        exit 0
    fi
    
    echo -e "\nGROUP\t\t\t\tTOTAL_LAG\tSTATE"
    echo "----------------------------------------------"
    
    echo "$GROUPS" | while read -r group; do
        [ -z "$group" ] && continue
        
        # Get lag
        LAG=$(kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVER" \
            --group "$group" --describe 2>/dev/null | \
            awk 'NR>1 && $6 ~ /^[0-9]+$/ {sum += $6} END {print sum+0}')
        
        # Get state
        STATE=$(kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVER" \
            --group "$group" --describe --state 2>/dev/null | \
            awk 'NR==2 {print $3}')
        
        printf "%-30s\t%s\t\t%s\n" "$group" "${LAG:-0}" "${STATE:-Unknown}"
    done
    
    echo -e "\n----------------------------------------------"
    echo "Use: $0 $BOOTSTRAP_SERVER <group-name> for detailed analysis"
fi

echo -e "\n=============================================="
echo "Lag analysis complete"
echo "=============================================="

# Alert thresholds (customize as needed)
echo -e "\n📊 Lag Alert Thresholds:"
echo "   Warning: > 10,000 messages"
echo "   Critical: > 100,000 messages"
