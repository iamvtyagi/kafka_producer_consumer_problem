import os
import pandas as pd
import matplotlib.pyplot as plt

def generate_plot():
    csv_file = 'throughput_logs.csv'
    output_image = 'throughput_plot.png'
    
    if not os.path.exists(csv_file):
        print(f"Error: {csv_file} not found. Run the consumer first to generate some data.")
        return

    try:
        # Load the CSV data
        df = pd.read_csv(csv_file)
        
        if df.empty:
            print("CSV is empty. No data to plot.")
            return

        # Setup modern dark theme styling
        plt.style.use('dark_background')
        fig, ax1 = plt.subplots(figsize=(12, 6.5), facecolor='#0f172a')
        ax1.set_facecolor('#1e293b')

        # We will plot index on X axis as time might contain restarts
        x_data = df.index
        
        # Plot Messages Per Second
        color_mps = '#38bdf8' # Cyan/Sky blue
        line_mps = ax1.plot(x_data, df['Messages_Per_Second'], color=color_mps, label='Messages / Sec', linewidth=2)
        ax1.set_xlabel('Elapsed Time (Seconds / Samples)', color='#94a3b8', fontsize=12, labelpad=10)
        ax1.set_ylabel('Current Throughput (msg/sec)', color=color_mps, fontsize=12, labelpad=10)
        ax1.tick_params(axis='y', labelcolor=color_mps, colors='#94a3b8')
        ax1.tick_params(axis='x', colors='#94a3b8')
        ax1.grid(True, color='#334155', linestyle='--', alpha=0.5)

        # Plot Average Throughput on the same Y-axis
        color_avg = '#c084fc' # Light Purple
        line_avg = ax1.plot(x_data, df['Average_Throughput'], color=color_avg, label='Average Throughput', linewidth=2.5, linestyle='--')
        
        # Title & Polish
        plt.title('Kafka Throughput & Performance Monitoring', color='#f8fafc', fontsize=16, pad=20, fontweight='bold')
        
        # Merge legends
        lines = line_mps + line_avg
        labels = [l.get_label() for l in lines]
        ax1.legend(lines, labels, loc='upper left', facecolor='#0f172a', edgecolor='#334155', fontsize=10)

        # Show final count annotation
        last_total = df['Total_Messages'].iloc[-1]
        ax1.text(0.98, 0.02, f"Total Processed: {last_total:,} messages", 
                 transform=ax1.transAxes, color='#94a3b8', fontsize=10,
                 horizontalalignment='right', verticalalignment='bottom',
                 bbox=dict(boxstyle='round,pad=0.5', facecolor='#0f172a', edgecolor='#334155', alpha=0.8))

        plt.tight_layout()
        plt.savefig(output_image, dpi=300, facecolor=fig.get_facecolor(), edgecolor='none')
        print(f"Graph successfully generated and saved to '{output_image}'.")
        
    except Exception as e:
        print(f"An error occurred while generating the plot: {e}")

if __name__ == '__main__':
    generate_plot()
