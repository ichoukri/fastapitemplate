from src.log import SizedLogBuffer


def main():
    log_buffer = SizedLogBuffer()
    # message simulation template '{"event": "user_login", "user": "john", "timestamp": "2024-12-16T10:30:00"}'
    for i in range(10):
        message = (
            '{"event": "event_%d", "user": "user_%d", "timestamp": "2024-12-16T10:30:%02d"}'
            % (i, i, i)
        )
        log_buffer.write(message)

    print("Log entries before timestamp 1782702200000:")
    entries_before = log_buffer.get_before_timestamp(1782702200000, lines=5)
    for ts, log in entries_before.items():
        print(f"{ts}: {log}")


if __name__ == "__main__":
    main()
