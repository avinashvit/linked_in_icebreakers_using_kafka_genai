import pandas as pd
import matplotlib.pyplot as plt


df = pd.read_csv("metrics.csv")

print(df)  


if len(df) < 2:
    print("Not enough data to plot. Run producer more times.")
    exit()

plt.plot(df["time"], df["latency"], marker='o')

plt.xlabel("Time")
plt.ylabel("Latency (seconds)")
plt.title("Kafka Latency Over Time")

plt.grid()
plt.tight_layout()

plt.savefig("latency_graph.png")

plt.show()