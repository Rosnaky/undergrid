# Runs in a container that has a volume of an app in /volume
set -e
MAX_FILE=1048576

fail() {
    echo "$1" >&2
    exit 1
}

inside() {
    path=$(realpath "/volume/$1")
    case $path in
        /volume | /volume/*) ;;
        *) fail "This link leads out of the volume" ;;
    esac
}

# Prints kind/size/name of each entry, since names cannot contain a slash
list_files() {
    inside "$1"
    cd "$path"
    for name in * .*; do
        case $name in . | ..) continue ;; esac
        size=0
        if [ -d "$name" ]; then
            kind=dir
        elif [ -f "$name" ]; then
            kind=file
            size=$(stat -Lc %s -- "$name")
        elif [ -e "$name" ] || [ -L "$name" ]; then
            kind=other
        else
            continue
        fi
        printf '%s/%s/%s\0' "$kind" "$size" "$name"
    done
}

read_file() {
    inside "$1"
    [ -f "$path" ] || fail "Not a file"
    [ "$(stat -c %s "$path")" -le $MAX_FILE ] ||
        fail "Files above 1 MB cannot be opened here, save the whole volume instead"
    cat "$path"
}

# The input is the old content, which has the given length, and then the new one
write_file() {
    inside "$1"
    cat > /tmp/input
    head -c "$2" /tmp/input | cmp -s - "$path" ||
        fail "The file was changed meanwhile, open it again"
    # The app never sees half of a file
    part=$(mktemp "${path%/*}/.undergrid-XXXXXX")
    trap 'rm -f "$part"' EXIT
    tail -c +$(($2 + 1)) /tmp/input > "$part"
    chown "$(stat -c %u:%g "$path")" "$part"
    chmod "$(stat -c %a "$path")" "$part"
    sync "$part"
    mv -f "$part" "$path"
}

"$@"
