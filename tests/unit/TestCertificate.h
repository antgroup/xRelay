// SPDX-License-Identifier: MIT
#pragma once
#include <openssl/pem.h>
#include <openssl/rsa.h>
#include <string>
#include <unistd.h>

namespace {
struct Certificate
{
    std::string cert, key, certPath, keyPath;
    ~Certificate()
    {
        if (!certPath.empty())
            unlink(certPath.c_str());
        if (!keyPath.empty())
            unlink(keyPath.c_str());
    }
    bool generate(long serial)
    {
        bssl::UniquePtr<RSA> rsa(RSA_new());
        bssl::UniquePtr<BIGNUM> exponent(BN_new());
        bssl::UniquePtr<EVP_PKEY> pkey(EVP_PKEY_new());
        bssl::UniquePtr<X509> x509(X509_new());
        if (!BN_set_word(exponent.get(), RSA_F4) || !RSA_generate_key_ex(rsa.get(), 2048, exponent.get(), nullptr) ||
            !EVP_PKEY_set1_RSA(pkey.get(), rsa.get()))
            return false;
        X509_set_version(x509.get(), 2);
        ASN1_INTEGER_set(X509_get_serialNumber(x509.get()), serial);
        X509_gmtime_adj(X509_get_notBefore(x509.get()), -60);
        X509_gmtime_adj(X509_get_notAfter(x509.get()), 3600);
        X509_set_pubkey(x509.get(), pkey.get());
        auto* name = X509_get_subject_name(x509.get());
        X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>("localhost"), -1, -1, 0);
        X509_set_issuer_name(x509.get(), name);
        if (!X509_sign(x509.get(), pkey.get(), EVP_sha256()))
            return false;
        bssl::UniquePtr<BIO> certBio(BIO_new(BIO_s_mem())), keyBio(BIO_new(BIO_s_mem()));
        if (!PEM_write_bio_X509(certBio.get(), x509.get()) ||
            !PEM_write_bio_PrivateKey(keyBio.get(), pkey.get(), nullptr, nullptr, 0, nullptr, nullptr))
            return false;
        char* data;
        long size = BIO_get_mem_data(certBio.get(), &data);
        cert.assign(data, size);
        size = BIO_get_mem_data(keyBio.get(), &data);
        key.assign(data, size);
        char certName[] = "/tmp/relay-smp-cert-XXXXXX", keyName[] = "/tmp/relay-smp-key-XXXXXX";
        int certFd = mkstemp(certName), keyFd = mkstemp(keyName);
        if (certFd < 0 || keyFd < 0)
            return false;
        certPath = certName;
        keyPath = keyName;
        const bool ok = write(certFd, cert.data(), cert.size()) == static_cast<ssize_t>(cert.size()) &&
                        write(keyFd, key.data(), key.size()) == static_cast<ssize_t>(key.size());
        close(certFd);
        close(keyFd);
        return ok;
    }
};
}  // namespace
