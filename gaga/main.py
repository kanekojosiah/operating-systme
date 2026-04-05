import threading
import random

LOWER_NUM = 1
UPPER_NUM = 10000
BUFFER_SIZE = 100
MAX_COUNT = 10000   

buffer = []
lock = threading.Lock()
not_full = threading.Condition(lock)
not_empty = threading.Condition(lock)

done_producing = False


all_file = open("all.txt", "w")
even_file = open("even.txt", "w")
odd_file = open("odd.txt", "w")


def producer():
    global done_producing

    for _ in range(MAX_COUNT):
        num = random.randint(LOWER_NUM, UPPER_NUM)

        with not_full:
            while len(buffer) >= BUFFER_SIZE:
                not_full.wait()

            buffer.append(num)
            all_file.write(str(num) + "\n")

            not_empty.notify_all()

    with lock:
        done_producing = True
        not_empty.notify_all()


def even_consumer():
    while True:
        with not_empty:
            while True:
                if len(buffer) == 0:
                    if done_producing:
                        return
                    not_empty.wait()
                else:
                    top = buffer[-1]
                    if top % 2 == 0:
                        buffer.pop()
                        even_file.write(str(top) + "\n")
                        not_full.notify_all()
                        break
                    else:
                        if done_producing:
                            return
                        not_empty.wait()


def odd_consumer():
    while True:
        with not_empty:
            while True:
                if len(buffer) == 0:
                    if done_producing:
                        return
                    not_empty.wait()
                else:
                    top = buffer[-1]
                    if top % 2 != 0:
                        buffer.pop()
                        odd_file.write(str(top) + "\n")
                        not_full.notify_all()
                        break
                    else:
                        if done_producing:
                            return
                        not_empty.wait()



t1 = threading.Thread(target=producer)
t2 = threading.Thread(target=even_consumer)
t3 = threading.Thread(target=odd_consumer)

t1.start()
t2.start()
t3.start()

t1.join()
t2.join()
t3.join()

all_file.close()
even_file.close()
odd_file.close()

print("Done!")
