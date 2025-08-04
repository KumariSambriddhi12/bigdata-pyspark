import os
import sys
import requests
from zipfile import ZipFile

def download_zip_file(url, output_dir):
    response = requests.get(url, stream=True)
    os.makedirs(output_dir, exist_ok=True)
    if response.status_code == 200:
        filename = os.path.join(output_dir, "downloaded.zip")
        with open(filename,"wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)
        print(f"Download zip file : {filename}")
        return filename
    else:
        raise Exception(f"Failed to download file Status code {response.status_code}")
    
def extract_zip_file(zip_filename, output_dir):

    with ZipFile(zip_filename, "r") as zip_file:
        zip_file.extractall(output_dir)

        print(f"Extracted files written to: {output_dir}")
        print("Removing the zip file")
        os.remove(zip_filename)


def fix_json_dict(output_dir):
    import json
    file_path = os.path.join(output_dir,"dict_artists.json")
    with open(file_path,"r") as f:
        data = json.load(f)

    with open(os.path.join(output_dir,"fixed_da.json"),"w", encoding="utf-8") as f_out:
        for key, value in data.items():
            record = {"id": key, "related_ids": value}
            json.dump(record, f_out, ensure_ascii=False)
            f_out.write("\n")
        print (f"File {file_path} has been fixed and written to {output_dir} as fixed_da.json")
    print("Removing the original file ")
    os.remove(file_path)

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Extraction path is required")
        print("Exame Usage:")
        print("python3 execute.py /home/Workspace/etl")
    else:                                                                           
        try:
            print("Starting Extraction Engine....")
            EXTRACT_PATH = sys.argv[1]
            KAGGLE_URL = "https://storage.googleapis.com/kaggle-data-sets/1993933/3294812/bundle/archive.zip?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=gcp-kaggle-com%40kaggle-161607.iam.gserviceaccount.com%2F20250721%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20250721T030048Z&X-Goog-Expires=259200&X-Goog-SignedHeaders=host&X-Goog-Signature=360f0bf2b210ed2885d28c4ea2c14a8700e629ddb3a465ed76aed7502a718b178f335fbdc6abc48136a7c1df9c94ded43f06f447774592a9d39fa14dea737ac86ed929046020ca5a75560a609c98f5707b053fa7be8d310d9c466e45edbc00ecc6cf3eee92deb24a267f214a441f6a599d3b33ad727b804e06fee486fab333ac68bf655f8815b76a0f4abc29138138b63d1d393ce7a21ada65e8a043d8c4243eae06aba6fe859fbb8f0c0abfb34a907c5f8ad8fed6979b727fcd33068ebf0b72bc0d69d25f2231ee8680aedd7362a9bd5ac71b296649bfa085e1f17aa8a6c040236a4e10cbdd7f92c232197ea346567eb1c37384673d2eeff0a49b0b5638f57d"
            zip_filename = download_zip_file(KAGGLE_URL, EXTRACT_PATH)
            extract_zip_file(zip_filename, EXTRACT_PATH)
            fix_json_dict(EXTRACT_PATH)
            print("Extraction Successfully completed!!!")
        except Exception as e:
            print(f"Error: {e}")


    
