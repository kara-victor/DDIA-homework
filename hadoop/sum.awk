BEGIN {
    FS = "\t"
}

NR > 1 && $1 != event_type {
    emit()
    count = 0
    cents = 0
}

{
    event_type = $1
    count += $2
    cents += $3
}

END {
    if (NR > 0) {
        emit()
    }
}

function emit() {
    printf "%s\t%.0f\t%.0f\n", event_type, count, cents
}
